# Standard Library Imports
import getpass
import os
import re
import signal
import socket
import sys
import threading
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass
from time import sleep, time

# Local Application Imports
from druncschema.generic_pb2 import OutcomeFlag, OutcomeStatus
from druncschema.process_manager_pb2 import (
    BootRequest,
    LogLines,
    LogRequest,
    ProcessDescription,
    ProcessInstance,
    ProcessInstanceList,
    ProcessQuery,
    ProcessRestriction,
    ProcessUUID,
)

# Third-Party Imports
from kubernetes import client, config, watch
from kubernetes.client.rest import ApiException
from kubernetes.config.config_exception import ConfigException

from drunc.grpc_settings import (
    CONTROLLER_ADVERTISE_ADDRESS_ENV,
    CONTROLLER_POD_IP_ENV,
)
from drunc.k8s_exceptions import (
    DruncK8sException,
    DruncK8sNamespaceException,
    DruncK8sNodeException,
    DruncK8sPodException,
)
from drunc.process_manager.configuration import (
    PROCESS_SHUTDOWN_ORDERING,
    ProcessManagerConfHandler,
    ProcessManagerTypes,
)
from drunc.process_manager.k8s_process_manager_settings import K8sProcessManagerSettings
from drunc.process_manager.process_manager import ProcessManager
from drunc.process_manager.utils import (
    compute_role_from_boot_request,
    format_hostname,
    on_parent_exit,
    validate_k8s_session_name,
)
from drunc.utils.utils import get_logger, resolve_localhost_to_hostname


@dataclass
class _LcsSessionState:
    """
    Holds all Local Connection Server (LCS) state for a single session (k8s namespace).

    Using a dataclass instead of parallel dicts prevents the fields from drifting
    out of sync and makes it obvious that they all describe the same LCS instance.
    A session that has no LCS simply has no entry in K8sProcessManager._lcs_state.
    """

    podname: str | None = None
    node_port: int | None = None
    is_booted: bool = False
    cluster_ip: str | None = None


class K8sPodWatcherThread(threading.Thread):
    def __init__(self, pm) -> None:
        """
        Initialize the pod watcher thread that monitors and notifies on pod events.

        Args:
            pm: The K8sProcessManager instance to watch.
        """
        threading.Thread.__init__(self)
        self.pm = pm
        self.daemon = True

    def run(self) -> None:
        """
        Run the pod watcher loop.

        Continuously watches for Kubernetes pod events across all namespaces
        managed by the process manager. Detects terminal pod states (Succeeded,
        Failed, or Deleted) and notifies the process manager of terminations.
        Automatically restarts the watch stream on API errors or disconnections.
        """
        self.pm.log.info("K8sPodWatcherThread started")
        while True:
            try:
                w = watch.Watch()
                stream = w.stream(
                    self.pm._core_v1_api.list_pod_for_all_namespaces,
                    label_selector=self.pm._get_creator_label_selector(),
                )
                for event in stream:
                    pod = event["object"]
                    metadata = pod.metadata
                    status = pod.status
                    phase = status.phase
                    proc_uuid = metadata.labels.get(f"uuid.{self.pm.drunc_label}")
                    session = metadata.namespace

                    if not proc_uuid:
                        continue

                    # Each event is one ADDED/MODIFIED/DELETED update for a pod.
                    # Restart keeps the process UUID but creates a new pod, so
                    # ignore events from an older pod of this process (e.g. a
                    # late DELETED event) by comparing Kubernetes pod UIDs.
                    # Repeat events are deduplicated in notify_termination.
                    if not self.pm._is_current_pod(proc_uuid, metadata.uid):
                        continue

                    self.pm.log.debug(
                        f"Watcher saw event: type={event['type']}, phase={phase}, uuid={proc_uuid}"
                    )

                    is_terminal_phase = phase in ["Succeeded", "Failed"]
                    is_deleted_event = event["type"] == "DELETED"

                    if is_terminal_phase or is_deleted_event:
                        exit_code = -1
                        reason = "Unknown"

                        self.pm.log.debug(
                            f"Pod {proc_uuid} terminated: phase={phase}, is_terminal={is_terminal_phase}, is_deleted={is_deleted_event}"
                        )
                        if phase == "Succeeded":
                            exit_code = 0
                            reason = "GracefulShutdown"
                        elif (
                            status.container_statuses
                            and status.container_statuses[0].state.terminated
                        ):
                            terminated_state = status.container_statuses[
                                0
                            ].state.terminated
                            exit_code = terminated_state.exit_code
                            reason = (
                                terminated_state.reason
                            )  # Finally, handle deleted events
                        elif is_deleted_event:
                            reason = "PodDeleted"

                        self.pm.log.debug(
                            f"Final result for pod {proc_uuid}: exit_code={exit_code}, reason={reason}"
                        )

                        self.pm.notify_termination(
                            proc_uuid, exit_code, reason, session
                        )

            except ApiException as e:
                if e.status == 410:
                    pass
                else:
                    self.pm.log.error(
                        f"K8s API error in watcher: {e}. Restarting watch."
                    )
                sleep(3)

            except Exception as e:
                self.pm.log.error(
                    "K8s watcher thread encountered an error, stacktrace present in the debug logs. Restarting watch."
                )
                self.pm.log.debug(f"K8s watcher thread error: {e}.")
                sleep(self.pm.watcher_retry_sleep)


class K8sProcessManager(ProcessManager):
    pm_type = ProcessManagerTypes.K8s

    def __init__(self, configuration: ProcessManagerConfHandler, **kwargs) -> None:
        """
        Manages processes as Kubernetes Pods.
        This ProcessManager interfaces with the Kubernetes API to start, stop, and monitor
        applications running in Pods.

        Args:
            configuration: The process manager configuration object containing image,
                settings (labels, service, pod_management, volumes, cleanup, checking),
                and other runtime parameters.
            **kwargs: Additional keyword arguments passed to the parent ProcessManager.

        Raises:
            ConfigException: If the Kubernetes configuration cannot be loaded.
        """

        # Get the username for the session. This is needed as k8s does not pass the
        # username through to the pod
        self.session = getpass.getuser()

        # Setup the loger
        self.log = get_logger("process_manager.k8s-process-manager")

        # Validate that the host this process manager is running on is part of a
        # kubernetes cluster
        try:
            config.load_kube_config()
        except ConfigException as e:
            self.log.critical("--- 🚨 KUBERNETES CONFIGURATION ERROR ---")
            self.log.critical(f"Failed to load kube-config: {e}")
            self.log.critical(
                "Please ensure 'kubectl' is configured correctly or the KUBECONFIG environment variable is set."
            )
            self.log.critical("----------------------------------------------")
            sys.exit(1)

        # Set up the hooks to the k8s API, makes later setup easier
        self._k8s_client = client
        self._core_v1_api = client.CoreV1Api()
        self._meta_v1_api = client.V1ObjectMeta
        self._pod_spec_v1_api = client.V1PodSpec
        self._api_error_v1_api = client.rest.ApiException

        # Storage for process orchestrator parameters
        self.managed_sessions = set()
        self.watchers = []
        self.sessions_pending_deletion = set()
        # proc_uuid -> (remaining_uuids, event) for its kill_and_wait() batch;
        # keeps concurrent kills (e.g. different sessions) from sharing state.
        self._pending_deletion_batches: dict[str, tuple[set[str], threading.Event]] = {}
        self._pending_deletion_lock = threading.Lock()
        # Kubernetes pod UIDs whose termination was already logged/recorded.
        # Every pod has its own UID, so a restarted process starts clean.
        self._notified_pod_uids: set[str] = set()
        self.final_exit_codes = {}
        # Process UUID -> Kubernetes pod UID (metadata.uid) of the process's
        # current pod. None while a (re)boot is in progress. Lets the watcher
        # drop events from the process's old pods.
        self._pod_uid_by_process_uuid: dict[str, str | None] = {}
        # Guards inserts/deletes on boot_request against concurrent iteration
        self.boot_request_lock = threading.Lock()
        # Boot requests of processes killed by name/uuid, kept (like the SSH
        # process manager) so 'restart' can boot them again. Guarded by
        # boot_request_lock.
        self._killed_boot_requests: dict[str, BootRequest] = {}
        # Per-session LCS state. Keyed by session (k8s namespace) name.
        # Use _lcs_state_for(session) to read and _lcs_state.pop(session) to clean up.
        self._lcs_state: dict[str, _LcsSessionState] = {}
        self._lcs_state_lock = threading.Lock()

        # Host verification cache: {hostname: (is_valid, timestamp)}
        self._host_cache = {}
        self._host_cache_lock = threading.Lock()

        # Get settings from the configuration object; this is the API used by the
        # current process-manager configuration handler and keeps the k8s manager
        # aligned with the rest of the PM stack.
        settings: K8sProcessManagerSettings = configuration.settings

        # CONFIGURATION - label defaults
        self.drunc_label = settings.labels.get("drunc_label", "drunc.daq")

        # Readout app selector
        self.perf_selector = settings.readout_app_selector.lower()

        # CONFIGURATION - per-pod service port number
        self.headless_discovery_port = settings.service.get(
            "headless_discovery_port", 80
        )

        # CONFIGURATION - pod startup management parameters
        self.kill_timeout = settings.pod_management.get("kill_timeout", 30)
        self.pod_ready_timeout = settings.pod_management.get("pod_ready_timeout", 60)

        # CONFIGURATION - restart cleanup parameters
        self.restart_cleanup_time = settings.cleanup.get("restart_cleanup_time", 10.0)
        self.restart_cleanup_polling = settings.cleanup.get(
            "restart_cleanup_polling", 0.5
        )
        self.kill_watch_fallback_poll_interval = settings.cleanup.get(
            "kill_watch_fallback_poll_interval", 5.0
        )

        # CONFIGURATION - volume mounts
        self.volume_configs = settings.volumes

        # CONFIGURATION - home path definition
        self.home_path_base = settings.home_path_base
        if not self.home_path_base:
            self.log.error(
                "No 'home_path_base' configured, exiting. Required as Kubernetes is "
                "stateless, so we must tell the process manager where to mount the "
                "user's home directory from the host."
            )
            sys.exit(1)

        # CONFIGURATION - timeouts and check parameters
        self.watcher_retry_sleep = settings.checking.get("watcher_retry_sleep", 5)
        self.pod_status_check_sleep = settings.checking.get("pod_status_check_sleep", 1)
        self._host_cache_expiry = settings.checking.get("host_cache_expiry", 300)
        self.service_startup_timeout = settings.checking.get(
            "service_startup_timeout", 30
        )
        self.socket_retry_timeout = settings.checking.get("socket_retry_timeout", 1.0)

        # super().__init__() starts the opmon publish thread
        super().__init__(configuration=configuration, session=self.session, **kwargs)

        # super().__init__() sets its own self.log
        self.log = get_logger("process_manager.k8s-process-manager")

        # _start_watcher() starts a thread that immediately needs _core_v1_api and
        # drunc_label -- so this must come after super().__init__().
        self._start_watcher()

        # Get and print the list of active namespaces managed by drunc
        namespaces = self._core_v1_api.list_namespace(
            label_selector=f"creator.{self.drunc_label}={self.__class__.__name__}"
        )
        namespace_names = [ns.metadata.name for ns in namespaces.items]
        namespace_list_str = "\n - ".join(namespace_names)
        if namespace_list_str:
            self.log.info(
                f"Active namespaces created by drunc:\n - {namespace_list_str}"
            )
        else:
            self.log.info("No active namespace created by drunc")

        # Set up signal handlers for cleanup when parent process dies
        self._setup_signal_handlers()

    def _start_watcher(self) -> None:
        """
        Start the background pod watcher thread.

        Creates and starts a K8sPodWatcherThread daemon thread that monitors
        pod lifecycle events and notifies the process manager of terminations.
        The thread reference is stored in self.watchers.
        """
        self.log.debug("Starting K8s pod watcher thread")
        t = K8sPodWatcherThread(pm=self)
        t.start()
        self.watchers.append(t)

    def _setup_signal_handlers(self) -> None:
        """
        Set up signal handlers to clean up pods when the process manager is terminated.

        Registers handlers for SIGTERM, SIGHUP, and SIGQUIT that trigger full
        cleanup of all managed pods before exiting. Also attempts to configure
        a parent death signal (Linux only) so that pods are cleaned up if the
        parent process dies unexpectedly.
        """

        def signal_handler(signum, frame):
            self.log.info(f"Received signal {signum}, cleaning up all pods...")
            try:
                self._terminate_impl()
            except Exception as e:
                self.log.error(f"Error during signal cleanup: {e}")
            finally:
                # Exit the process
                os._exit(0)

        # Register signal handlers for common termination signals
        signal.signal(signal.SIGTERM, signal_handler)
        signal.signal(signal.SIGHUP, signal_handler)
        signal.signal(signal.SIGQUIT, signal_handler)

        # Set up parent death signal (Linux only)
        try:
            on_parent_exit(signal.SIGTERM)()
        except Exception as e:
            self.log.debug(
                f"Could not set parent death signal (may not be supported on this platform): {e}"
            )

    def notify_termination(
        self,
        proc_uuid: str,
        exit_code: int,
        reason: str,
        session: str,
    ) -> None:
        """
        Callback for when the current pod of a process terminates.

        Updates the final exit code, and signals the waiting kill_and_wait()
        batch (if any) once every uuid in it is confirmed. Events from replaced
        pods are filtered out by the watcher (see _is_current_pod).

        Args:
            proc_uuid: UUID of the terminated process.
            exit_code: The integer exit code of the terminated pod.
            reason: A string describing the termination reason (e.g. 'GracefulShutdown', 'PodDeleted').
            session: The Kubernetes namespace (session) the pod belonged to.
        """
        self.log.debug(f"notify_termination called for '{proc_uuid}'.")
        # None if no pod was ever created for this boot
        pod_uid = self._pod_uid_by_process_uuid.get(proc_uuid)

        # Only record/publish each pod's termination once. The batch
        # confirmation below must still run: a pod that already exited (and was
        # reported) can later be deleted by kill, which waits on that batch.
        with self._pending_deletion_lock:
            first_notification = (
                pod_uid is None or pod_uid not in self._notified_pod_uids
            )
            if pod_uid is not None:
                self._notified_pod_uids.add(pod_uid)

        # Publish a log message and to kafka for each process that is terminated
        br = self.boot_request.get(proc_uuid)
        if first_notification and br is not None:
            # Get the exit data, and compose a message for tty viewing
            self.final_exit_codes[proc_uuid] = exit_code
            meta = br.process_description.metadata

            # Same wording as the SSH process manager. Pods stopped by the
            # process manager were killed through their PID 1 (the preStop hook
            # sends SIGQUIT to C++ apps); other terminations are unexpected.
            if proc_uuid in self.expected_dead_applications:
                how = "by the process manager"
                if exit_code == 0 and self._stops_with_sigquit(
                    meta.name, compute_role_from_boot_request(br)
                ):
                    self.log.info(
                        f"Remote process {proc_uuid} terminated gracefully "
                        "following SIGQUIT signal."
                    )
            else:
                how = "unexpectedly"

            # Publish this information; -1 means no exit status was seen.
            # Kubernetes' generic reasons only restate the exit code ("Error"
            # for non-zero, "Completed" for zero) and are left out: the log
            # checks of the integration tests flag any line containing "Error".
            # Specific ones (e.g. OOMKilled, PodDeleted) are shown.
            shown_exit_code = "N/A" if exit_code == -1 else exit_code
            shown_reason = (
                "" if reason in ("Error", "Completed") else f" Reason: {reason}."
            )
            self.log.info(
                f"Process '{meta.name}' (session: '{session}', user: '{meta.user}') "
                f"was terminated {how} through the remote pid. "
                f"Reported exit code: {shown_exit_code}.{shown_reason}"
            )

            # Same contract as the SSH process manager: a death the process
            # manager did not ask for is reported through ERS as critical.
            # Runs on the watcher thread, so never let it raise.
            if proc_uuid not in self.expected_dead_applications:
                try:
                    self.add_process_to_expected_dead_processes(
                        proc_uuid, unexpected=True, reason=reason
                    )
                except Exception as e:
                    self.log.error(
                        f"Failed to report the unexpected death of '{meta.name}' "
                        f"(uuid: {proc_uuid}) through ERS: {e}"
                    )

            # If the terminated pod was the LCS for its session, remove all LCS
            # state for this session. A partial reset (e.g. only is_booted=False)
            # would leave stale podname/port/node_port fields that could mislead
            # a future LCS boot — including one that lands on a different node.
            # Popping the entry is consistent with the invariant: "no LCS = no entry".
            with self._lcs_state_lock:
                lcs = self._lcs_state.get(session)
                if lcs is not None and lcs.podname == meta.name:
                    self.log.info(
                        f"LCS pod '{meta.name}' for session '{session}' has terminated; "
                        "removing LCS state so any future boot starts from a clean slate."
                    )
                    self._lcs_state.pop(session, None)

        # Confirm against this uuid's batch
        with self._pending_deletion_lock:
            batch = self._pending_deletion_batches.pop(proc_uuid, None)
            if batch is not None:
                remaining_uuids, batch_event = batch
                remaining_uuids.discard(proc_uuid)
                all_done = not remaining_uuids
                remaining = len(remaining_uuids)

        if batch is not None:
            self.log.debug(
                f"Watcher confirmed termination of {proc_uuid}. {remaining} pods remaining in this batch."
            )
            if all_done:
                self.log.debug("All pods in this batch terminated, setting event.")
                batch_event.set()

    def _is_current_pod(self, proc_uuid: str, pod_uid: str | None) -> bool:
        """
        Checks whether a watch event comes from the current pod of a process.

        The current pod is the one created by the latest boot or restart of
        the process with this process UUID. Restart keeps the process UUID but
        creates a new pod with a new Kubernetes pod UID, so the pod UID is
        used to tell the old pod's events apart from the new one's.

        Args:
            proc_uuid: The process UUID, read from the pod's uuid label.
            pod_uid: The event's pod UID.

        Returns:
            True if the event should be handled, False if it is from a replaced pod.
        """
        if proc_uuid not in self._pod_uid_by_process_uuid:
            return True
        return self._pod_uid_by_process_uuid[proc_uuid] == pod_uid

    def is_alive(self, podname: str, session: str) -> bool:
        """
        Checks if a pod is currently in the 'Running' phase.

        Args:
            podname: The name of the pod to check.
            session: The Kubernetes namespace (session) containing the pod.

        Returns:
            True if the pod exists and its phase is 'Running', False otherwise.
        """

        try:
            # Attempt to get the pod status, if you can the pod is alive
            pod_status = self._core_v1_api.read_namespaced_pod_status(podname, session)
            return pod_status.status.phase == "Running"
        except self._api_error_v1_api as e:
            # Error 404 implies that if pod is not found, i.e. it is not alive
            if e.status == 404:
                return False
            # If some other exception occurs, the pod is not found and the cause of the
            # exception is logged.
            self.log.error(f"Error checking status for pod {session}.{podname}: {e}")
            return False

    def _get_creator_label_selector(self) -> str:
        """
        Returns the label selector for objects created by this class.

        Returns:
            A label selector string in the format 'creator.{drunc_label}={class_name}'.
        """
        return f"creator.{self.drunc_label}={self.__class__.__name__}"

    def _is_local_connection_server(
        self, tree_labels: dict[str, str], podname: str
    ) -> bool:
        """
        Check if a pod is the local connection server by inspecting its role label and name.

        Args:
            tree_labels: Dictionary of labels assigned to the pod (including role labels).
            podname: The name of the pod.

        Returns:
            True if the pod has the 'infrastructure-applications' role and
            'local-connection-server' appears in the pod name, False otherwise.
        """
        role_key = f"role.{self.drunc_label}"
        return (
            tree_labels.get(role_key) == "infrastructure-applications"
            and "local-connection-server" in podname
        )

    def _stops_with_sigquit(self, podname: str, role: str) -> bool:
        """
        Check if a pod gets the preStop hook sending SIGQUIT to its PID 1, i.e.
        it runs a C++ DAQ app (not a controller nor the local connection server).

        Args:
            podname: The name of the pod.
            role: The role of the process (see compute_role_from_boot_request).

        Returns:
            True if the pod is stopped with SIGQUIT, False otherwise.
        """
        return "controller" not in role and not self._is_local_connection_server(
            {f"role.{self.drunc_label}": role}, podname
        )

    def _is_root_controller(self, tree_labels: dict[str, str]) -> bool:
        """
        Check if a pod is the root controller by inspecting its role label.

        Args:
            tree_labels: Dictionary of labels assigned to the pod (including role labels).

        Returns:
            True if the pod has the 'root-controller' role label, False otherwise.
        """
        return tree_labels.get(f"role.{self.drunc_label}") == "root-controller"

    def _lcs_state_for(self, session: str) -> _LcsSessionState:
        """
        Return the LCS state for *session*, creating a fresh entry if absent.

        Centralises dict access so callers never deal with missing-key logic.
        Thread-safe: the check-then-create is performed under _lcs_state_lock.
        """
        with self._lcs_state_lock:
            if session not in self._lcs_state:
                self._lcs_state[session] = _LcsSessionState()
            return self._lcs_state[session]

    def _is_host_cached(self, host: str) -> None | bool:
        """
        Check if host is cached and not expired.

        Args:
            host: The hostname string to look up in the cache.

        Returns:
            True if the host is cached and valid, False if cached and invalid,
            or None if not in the cache or the cache entry has expired.
        """
        with self._host_cache_lock:
            # If the host has not been cached already, ignore it
            if host not in self._host_cache:
                return None

            # Retrieve the currently stored metadata, validate that it has not expired
            is_valid, timestamp = self._host_cache[host]
            if time() - timestamp > self._host_cache_expiry:
                del self._host_cache[host]
                return None
            return is_valid

    def _verify_host_in_cluster(self, target_host: str) -> bool:
        """
        Verifies that the target host is available in the Kubernetes cluster.

        Checks the host cache first, then queries the Kubernetes API to confirm
        the node exists, is Ready, and is schedulable. Caches the result for
        future lookups.

        Args:
            target_host: The hostname of the Kubernetes node to verify.

        Returns:
            True if the host is available, Ready, and schedulable.

        Raises:
            DruncK8sNodeException: If the host is not part of the cluster, not ready, or cordoned.
            DruncK8sException: If there is a permission error or other API failure.
        """
        # If the host has already been cached, check if it is valid and return that state
        target_host = format_hostname(target_host)
        cached = self._is_host_cached(target_host)
        if cached is not None:
            if cached:
                self.log.debug(f"Host '{target_host}' cached (valid)")
                return True
            else:
                raise DruncK8sNodeException(
                    f"Host '{target_host}' was previously verified as unavailable"
                )

        # The host has not already been checked, check it and assign the data to the
        # cache
        try:
            # Check node is ready and schedulable
            target_node = self._core_v1_api.read_node(name=target_host)
            is_ready = any(
                c.type == "Ready" and c.status == "True"
                for c in target_node.status.conditions or []
            )
            is_schedulable = not (target_node.spec and target_node.spec.unschedulable)

            # Host is not usable, store this metadata, raise the exception
            if not is_ready or not is_schedulable:
                with self._host_cache_lock:
                    self._host_cache[target_host] = (False, time())
                reason = "not ready" if not is_ready else "cordoned"
                raise DruncK8sNodeException(f"Host '{target_host}' {reason}")

            # Host is usable, store this information
            with self._host_cache_lock:
                self._host_cache[target_host] = (True, time())
            self.log.info(f"Host '{target_host}' verified and available")
            return True

        except self._api_error_v1_api as e:
            # If the host is not part of the cluster, this will raise the 404
            if e.status == 404:
                with self._host_cache_lock:
                    self._host_cache[target_host] = (False, time())
                raise DruncK8sNodeException(
                    f"Target host '{target_host}' is not part of the Kubernetes cluster"
                )
            # If permissions are denied
            elif e.status in [401, 403]:
                raise DruncK8sException(
                    f"Permission denied accessing cluster to verify '{target_host}': {e}"
                )
            # Otherwise
            raise DruncK8sException(f"Failed to verify host '{target_host}': {e}")
        except Exception as e:
            raise DruncK8sException(f"Error verifying host '{target_host}': {e}")

    def _create_namespace_and_wait_for_active(self, session: str) -> None:
        """
        Constructs a V1Namespace with privileged pod-security enforcement and the
        creator label already set, creates it via the Kubernetes API, then polls
        until its phase becomes 'Active' (up to restart_cleanup_time seconds). On
        success, adds the session to managed_sessions.

        Args:
            session: The name of the Kubernetes namespace to create.

        Raises:
            DruncK8sException: If there is an API error while reading the namespace status.
            DruncK8sNamespaceException: If the namespace does not become Active within the timeout.
        """
        self.log.info(f'Creating "{session}" namespace.')
        namespace_manifest = client.V1Namespace(
            api_version="v1",
            kind="Namespace",
            metadata=self._meta_v1_api(
                name=session,
                labels={
                    "pod-security.kubernetes.io/enforce": "privileged",
                    f"creator.{self.drunc_label}": self.__class__.__name__,
                },
            ),
        )
        self._core_v1_api.create_namespace(body=namespace_manifest)

        # Wait until namespace is Active
        start = time()
        while time() - start < self.restart_cleanup_time:
            try:
                ns = self._core_v1_api.read_namespace(name=session)
                phase = getattr(ns.status, "phase", None)
                if phase == "Active":
                    self.log.info(f"Namespace '{session}' is Active and ready.")
                    break
            except self._api_error_v1_api as e:
                if e.status != 404:
                    raise DruncK8sException(f"Error reading namespace '{session}': {e}")
            sleep(self.restart_cleanup_polling)
        else:
            raise DruncK8sNamespaceException(
                f"Namespace '{session}' not ready after {self.restart_cleanup_time} seconds."
            )

        self.managed_sessions.add(session)

    def _prepare_namespace(self, session) -> None:
        """
        If the namespace already exists and is in 'Terminating' state, waits for it to
        be fully deleted before recreating it. If the namespace exists and is active,
        raises an error. If it does not exist (404), creates it from scratch.

        Args:
            session: The name of the Kubernetes namespace to prepare.

        Raises:
            DruncK8sNamespaceException: If the namespace already exists and is active, or if
                a terminating namespace does not complete deletion within the timeout.
            DruncK8sException: If an unexpected API error occurs while checking or waiting
                for the namespace.
        """
        if session in self.sessions_pending_deletion:
            self.sessions_pending_deletion.remove(session)

        if session in self.managed_sessions:
            return

        try:
            namespace = self._core_v1_api.read_namespace(name=session)
            # Check if namespace is in Terminating state
            if namespace.metadata.deletion_timestamp is not None:
                self.log.info(
                    f"Namespace '{session}' is in Terminating state. Waiting for deletion to complete..."
                )
                # Wait for namespace to be fully deleted
                start_time = time()
                while time() - start_time < self.restart_cleanup_time:
                    try:
                        self._core_v1_api.read_namespace(name=session)
                        # Namespace still exists, continue waiting
                        sleep(self.restart_cleanup_polling)
                    except self._api_error_v1_api as e:
                        if e.status == 404:
                            # Namespace is now deleted, break and create new one
                            self.log.info(
                                f"Namespace '{session}' has been fully deleted. Proceeding with creation."
                            )
                            self._create_namespace_and_wait_for_active(session)
                            return
                        else:
                            raise DruncK8sException(
                                f"Error while waiting for namespace '{session}' deletion: {e}"
                            )
                    # Timeout reached
                raise DruncK8sNamespaceException(
                    f"Timeout waiting for namespace '{session}' to be deleted. "
                    f"Please wait and try again, or use a different session name."
                )
            else:
                # Namespace exists and is not terminating
                raise DruncK8sNamespaceException(
                    f"Namespace '{session}' already exists. Please use a different session name."
                )

        except self._api_error_v1_api as e:
            if e.status == 404:
                self._create_namespace_and_wait_for_active(session)
            else:
                raise DruncK8sException(f"Failed to check namespace '{session}': {e}")

    def _create_headless_service(self, podname, session, pod_uid) -> None:
        """
        Create a headless Kubernetes Service for inter-pod DNS discovery.

        Builds and creates a headless Service (clusterIP=None) that selects the
        pod by its 'app' label. The service is owned by the pod via an
        OwnerReference so it is automatically garbage-collected when the pod
        is deleted. Silently ignores 409 Conflict errors (service already exists).

        Args:
            podname - the name of the pod (also used as the service name)
            session - the Kubernetes namespace (session) to create the service in
            pod_uid - the UID of the owning pod for the OwnerReference

        Raises:
            DruncK8sException - if the service creation fails with a non-409 error
        """
        service_manifest = client.V1Service(
            api_version="v1",
            kind="Service",
            metadata=self._meta_v1_api(
                name=podname,
                namespace=session,
                labels={f"creator.{self.drunc_label}": self.__class__.__name__},
                owner_references=[
                    client.V1OwnerReference(
                        api_version="v1",
                        kind="Pod",
                        name=podname,
                        uid=pod_uid,
                        controller=True,
                        block_owner_deletion=True,
                    )
                ],
            ),
            spec=client.V1ServiceSpec(
                cluster_ip="None",
                selector={"app": podname},
                ports=[
                    client.V1ServicePort(
                        port=self.headless_discovery_port,
                        target_port=self.headless_discovery_port,
                    )
                ],
            ),
        )
        try:
            self._core_v1_api.create_namespaced_service(
                namespace=session, body=service_manifest
            )
            self.log.info(f'Created headless service "{session}.{podname}"')
        except self._api_error_v1_api as e:
            if e.status != 409:
                self.log.error(f"Failed to create headless service for {podname}: {e}")

    def _create_nodeport_service(
        self,
        podname: str,
        session: str,
        pod_uid: str,
        port: int,
        node_port: int,
    ) -> None:
        """
        Create a NodePort Kubernetes Service for external access.

        Builds and creates a NodePort Service with externalTrafficPolicy=Local.
        The service is owned by the pod via an OwnerReference.

        Args:
            podname   - the name of the pod (also used as the service name)
            session   - the Kubernetes namespace (session) to create the service in
            pod_uid   - the UID of the owning pod for the OwnerReference
            port      - the container port to expose
            node_port - the fixed NodePort to allocate on cluster nodes

        Raises:
            DruncK8sException - if the NodePort is already in use or another API error occurs
        """
        service_manifest = client.V1Service(
            api_version="v1",
            kind="Service",
            metadata=self._meta_v1_api(
                name=podname,
                namespace=session,
                labels={f"creator.{self.drunc_label}": self.__class__.__name__},
                owner_references=[
                    client.V1OwnerReference(
                        api_version="v1",
                        kind="Pod",
                        name=podname,
                        uid=pod_uid,
                        controller=True,
                        block_owner_deletion=True,
                    )
                ],
            ),
            spec=client.V1ServiceSpec(
                type="NodePort",
                external_traffic_policy="Local",
                selector={"app": podname},
                ports=[
                    client.V1ServicePort(
                        protocol="TCP",
                        port=port,
                        target_port=port,
                        node_port=node_port,
                    )
                ],
            ),
        )
        start_time = time()
        retried_after_gone = False
        while True:
            try:
                self._core_v1_api.create_namespaced_service(
                    namespace=session, body=service_manifest
                )
                self.log.info(
                    f'Created NodePort service "{session}.{podname}" on port {port} '
                    f"(NodePort: {node_port} for external access)"
                )
                return
            except self._api_error_v1_api as e:
                # On restart, the previous pod's service (same name and NodePort)
                # is garbage-collected asynchronously after the pod is deleted.
                # Retry only while that old service is still there; any other
                # 409/422 (port held by another service, port out of range)
                # fails straight away.
                if e.status in (409, 422):
                    try:
                        old = self._core_v1_api.read_namespaced_service(
                            podname, session
                        ).metadata
                        owners = {o.uid for o in old.owner_references or []}
                        is_old = bool(old.deletion_timestamp or owners - {pod_uid})
                        gone = False
                    except self._api_error_v1_api as read_error:
                        is_old, gone = False, read_error.status == 404
                    if gone and not retried_after_gone:
                        # It went away since the create call: try once more
                        retried_after_gone = True
                        continue
                    if is_old and time() - start_time < self.restart_cleanup_time:
                        sleep(self.restart_cleanup_polling)
                        continue

                # 409="Conflict" / 422="Unprocessable Entity"
                body = (e.body or "").lower()
                if e.status in (409, 422) and (
                    "already allocated" in body or "port is already in use" in body
                ):
                    error_message = (
                        f"NodePort {node_port} is already in use by another service. "
                        f"Cannot start '{podname}'."
                    )
                else:
                    error_message = f"Failed to create NodePort service for {podname}: {e.reason} ({e.status})"
                self.log.error(error_message)
                raise DruncK8sException(error_message) from e

    def _get_pod_volumes_and_mounts(
        self, boot_request: BootRequest
    ) -> tuple[list[client.V1Volume], list[client.V1VolumeMount]]:
        """
        Prepares all pod volumes and container mounts, including static
        configs, performance hardware, and dynamic data/home mounts.

        Assembles volumes from JSON configuration, auto-mounts the user's home
        directory if configured, adds a log mount from process_logs_path, and
        attaches the data_mount from the boot request's process restriction.

        Args:
            boot_request: The BootRequest containing process description (for log path)
                and process restriction (for data_mount path).

        Returns:
            A tuple of (pod_volumes, container_volume_mounts) where pod_volumes is a
            list of V1Volume objects and container_volume_mounts is a list of
            V1VolumeMount objects.
        """
        pod_volumes = []
        container_volume_mounts = []

        # Check for readout apps
        pod_name = boot_request.process_description.metadata.name
        is_perf_app = self.perf_selector in pod_name.lower()

        # Set HugePages
        if is_perf_app:
            self.log.info(f"Adding native HugePages for performance app '{pod_name}'")
            pod_volumes.append(
                client.V1Volume(
                    name="hugepages",
                    empty_dir=client.V1EmptyDirVolumeSource(medium="HugePages"),
                )
            )
            container_volume_mounts.append(
                client.V1VolumeMount(name="hugepages", mount_path="/dev/hugepages")
            )

        # Volumes from json config
        for vc in self.volume_configs:
            if (
                vc["name"] in ["hugepages", "vfio", "intel-firmware"]
                and not is_perf_app
            ):
                continue

            if any(v.name == vc["name"] for v in pod_volumes):
                continue

            pod_volumes.append(
                client.V1Volume(
                    name=vc["name"],
                    host_path=client.V1HostPathVolumeSource(
                        path=vc["host_path"], type="Directory"
                    ),
                )
            )
            container_volume_mounts.append(
                client.V1VolumeMount(
                    name=vc["name"],
                    mount_path=vc["mount_path"],
                    read_only=vc.get("read_only", True),
                )
            )

        # Dynamic HOME mount
        username = self._get_username()
        target_home_path = f"{self.home_path_base}/{username}"

        is_covered = False
        for vm in container_volume_mounts:
            if vm.mount_path == target_home_path or target_home_path.startswith(
                vm.mount_path + "/"
            ):
                self.log.debug(
                    f"Home path '{target_home_path}' is already covered by mount '{vm.mount_path}'"
                )
                is_covered = True
                break

        if not is_covered:
            self.log.info(f"Auto-mounting home directory: '{target_home_path}'")
            vol_name = f"home-{username}"

            pod_volumes.append(
                client.V1Volume(
                    name=vol_name,
                    host_path=client.V1HostPathVolumeSource(
                        path=target_home_path, type="Directory"
                    ),
                )
            )
            container_volume_mounts.append(
                client.V1VolumeMount(
                    name=vol_name,
                    mount_path=target_home_path,
                    read_only=False,
                )
            )

        # Add log_mount from process_logs_path
        log_dir = None
        log_file_path = boot_request.process_description.process_logs_path
        if log_file_path:
            log_dir = os.path.dirname(log_file_path)
            self.log.info(f"Adding 'log-mount' for directory: '{log_dir}'")

            pod_volumes.append(
                client.V1Volume(
                    name="log-mount",
                    host_path=client.V1HostPathVolumeSource(
                        path=log_dir,
                        type="DirectoryOrCreate",
                    ),
                )
            )
            container_volume_mounts.append(
                client.V1VolumeMount(
                    name="log-mount",
                    mount_path=log_dir,
                    read_only=False,
                )
            )

        # Add dynamic data_mount
        data_mount_path = None
        if boot_request.process_restriction.data_mount:
            mount_req = boot_request.process_restriction.data_mount
            self.log.info(f"Found data_mount request: '{mount_req}'")

            # Use normpath to safely handle both "." and "./"
            if os.path.normpath(mount_req) == ".":
                data_mount_path = (
                    boot_request.process_description.process_execution_directory
                )
                self.log.info(
                    f"Resolving '{mount_req}' data_mount to process_execution_directory: '{data_mount_path}'"
                )
            else:
                data_mount_path = mount_req
                self.log.info(f"Using provided data_mount path: '{data_mount_path}'")

            if data_mount_path:
                if data_mount_path == log_dir:
                    self.log.info(
                        f"Skipping 'data-mount' as its path '{data_mount_path}' is already covered by 'log-mount'."
                    )
                else:
                    self.log.info(
                        f"Adding 'data-mount' for directory: '{data_mount_path}'"
                    )
                    pod_volumes.append(
                        client.V1Volume(
                            name="data-mount",
                            host_path=client.V1HostPathVolumeSource(
                                path=data_mount_path,
                                type="Directory",
                            ),
                        )
                    )
                    container_volume_mounts.append(
                        client.V1VolumeMount(
                            name="data-mount",
                            mount_path=data_mount_path,
                            read_only=False,
                        )
                    )

        return pod_volumes, container_volume_mounts

    def _get_tree_labels(
        self, tree_id: str, podname: str, boot_request: BootRequest
    ) -> dict[str, str]:
        """
        Determines the role of a pod based on its tree_id and executable type,
        and returns a dictionary of labels to be applied.

        Role mapping:
            - tree_id '0'                              -> root-controller
            - tree_id root != '0' (e.g. '1', '2')     -> infrastructure-applications
            - tree_id starts with '0' + controller exe -> segment-controller
            - tree_id starts with '0' + non-controller -> application
            - otherwise                                -> unknown

        The executable name is used to distinguish segment-controllers from
        applications, since both can appear at any depth under the root segment
        and share the same tree_id format.

        Args:
            tree_id: The dot-separated tree identifier string (e.g. '0', '1', '0.1', '0.1.2').
            podname: The name of the pod (used for logging).
            boot_request: The BootRequest for this process, used to inspect the
                executable and determine if it is a controller.

        Returns:
            A dictionary of labels containing 'tree-id.{drunc_label}' and
            'role.{drunc_label}' keys with their corresponding values.
        """
        role = compute_role_from_boot_request(boot_request)

        labels = {f"tree-id.{self.drunc_label}": tree_id}
        labels[f"role.{self.drunc_label}"] = role
        self.log.info(
            f"Assigning labels for '{podname}': role={role}, tree-id={tree_id}"
        )
        return labels

    def _build_container_env(
        self, boot_request: BootRequest, tree_labels: dict[str, str]
    ) -> list[client.V1EnvVar]:
        """
        Builds the list of environment variables for the container.

        Sets USER and HOME based on the boot request or host configuration,
        defaults DOTDRUNC if not provided, and adds the pod IP
        (CONTROLLER_POD_IP_ENV) via the Kubernetes Downward API for
        root-controller pods.

        Args:
            boot_request: The BootRequest containing the process description with
                environment variables and user metadata.
            tree_labels: Dictionary of labels assigned to the pod (used to determine
                if the pod IP should be injected).

        Returns:
            A list of V1EnvVar objects representing the container environment variables.
        """

        # Parse initial environment variables and user information from the boot request
        env_vars = boot_request.process_description.env
        username_from_br: str | None = boot_request.process_description.metadata.user

        # Initialize the username variable for lookup if not provided in boot request
        username_from_pm: str | None = None

        # Assign USER from boot request metadata if available, otherwise look it up.
        if username_from_br:
            self.log.debug(
                f"Setting USER env. var. from boot request: {username_from_br}"
            )
            env_vars["USER"] = username_from_br
        else:
            username_from_pm = self._get_username()
            if username_from_pm:
                self.log.debug(
                    f"Setting USER env. var. from lookup: {username_from_br}"
                )
                env_vars["USER"] = username_from_pm
            else:
                err_msg: str = (
                    "Unable to determine username for environment variable and USER "
                    "not set in boot request metadata. Exiting."
                )
                self.log.error(err_msg)
                raise RuntimeError(err_msg)

        # Set HOME if home_path_base is configured. This is done manually ane explicitly
        # for k8s as k8s does not use the OS user env var and does not automatically set
        # HOME as per the non-k8s ProcessManagers.
        # Note - HOME is not generally used by the DAQ applications, and is enforced
        # here to ensure that if it is used, it is set to a consistent and expected path
        # as other functions (e.g. os.expanduser) may not work as expected in the k8s
        # environment without it.
        home_path: str = self.home_path_base + "/" + env_vars.get("USER")
        self.log.debug(f"Setting HOME environment variable to: {home_path}")
        if "HOME" in env_vars:
            self.log.warning(
                f"HOME environment variable is already set to '{env_vars['HOME']}' but "
                f"will be overridden to '{home_path}' based on home_path_base "
                "configuration."
            )
        env_vars["HOME"] = home_path

        if "DOTDRUNC" not in env_vars:
            dotdrunc_path = os.getenv("DOTDRUNC", home_path + "/.drunc.json")
            env_vars["DOTDRUNC"] = dotdrunc_path

        # Build environment variable list
        container_env = [client.V1EnvVar(name=k, value=v) for k, v in env_vars.items()]

        # Add the pod IP via the Downward API for the root-controller
        if self._is_root_controller(tree_labels):
            pod_ip_env = client.V1EnvVar(
                name=CONTROLLER_POD_IP_ENV,
                value_from=client.V1EnvVarSource(
                    field_ref=client.V1ObjectFieldSelector(field_path="status.podIP")
                ),
            )
            container_env.append(pod_ip_env)
            self.log.debug(
                f"Added {CONTROLLER_POD_IP_ENV} via Downward API for root-controller"
            )

            # The pod IP changes on every restart: advertise the NodePort
            # address <node IP>:<port> instead (node_port == port), which does
            # not. The node IP is used rather than the node name, which clients
            # may not resolve to the node (e.g. in kind, it is the CI runner's
            # own hostname).
            port = self._extract_port_from_cmd(boot_request)
            if port:
                container_env += [
                    client.V1EnvVar(
                        name="HOST_IP",
                        value_from=client.V1EnvVarSource(
                            field_ref=client.V1ObjectFieldSelector(
                                field_path="status.hostIP"
                            )
                        ),
                    ),
                    # $(HOST_IP) is expanded by Kubernetes
                    client.V1EnvVar(
                        name=CONTROLLER_ADVERTISE_ADDRESS_ENV,
                        value=f"grpc://$(HOST_IP):{port}",
                    ),
                ]

        return container_env

    def _build_pod_main_container(
        self,
        podname: str,
        boot_request: BootRequest,
        lcs_port: int | None,
        container_volume_mounts: list[client.V1VolumeMount],
        tree_labels: dict[str, str],
    ) -> client.V1Container:
        """
        Build the primary pod container manifest from a boot request.

        Parse the executable and arguments, prepend 'exec' to the final C++
        application command, expose the connectivity service port for LCS pods,
        add preStop hooks to send SIGQUIT to daq_applications, redirect log
        output to file via tee, add signal traps for the local connectivity
        service (gunicorn), replace hostnames with the pod IP for root controllers,
        and assemble the final V1Container with environment, security context,
        and volume mounts.

        Args:
            podname - name of the pod to generate
            boot_request - definition of the environment and executable to run
            lcs_port - port number of the local connectivity service (None if not LCS)
            container_volume_mounts - list of volumes to mount in this container
            tree_labels - the labels defining the application tree ID and role

        Returns:
            main_container - the fully configured V1Container object
        """

        pod_image = self.configuration.image
        exec_and_args_list = boot_request.process_description.executable_and_arguments

        # Build command to exec
        command_parts = []
        for i, e_and_a in enumerate(exec_and_args_list):
            is_last_command = i == len(exec_and_args_list) - 1
            prefix = ""

            if (
                is_last_command
                and e_and_a.exec != "source"
                and not self._is_local_connection_server(tree_labels, podname)
            ):
                prefix = "exec "

            if self._is_root_controller(tree_labels):
                # Replace hostname with the pod IP environment variable in
                # protocol://hostname:port addresses; it is injected via the
                # Kubernetes Downward API
                # The other pods need to use the pod IP to connect to the root-controller
                # This is because the root-controller uses NodePort and can not use host network
                # The other pods use Headless and can use host network
                modified_args = []
                for arg in e_and_a.args:
                    modified_arg = re.sub(
                        r"(grpc://)([^:]+)(:\d+)",
                        rf"\g<1>${{{CONTROLLER_POD_IP_ENV}}}\g<3>",
                        arg,
                    )
                    modified_args.append(modified_arg)
                command_parts.append(prefix + " ".join([e_and_a.exec] + modified_args))
            else:
                command_parts.append(
                    prefix + " ".join([e_and_a.exec] + list(e_and_a.args))
                )

        main_command_chain = " && ".join(command_parts)

        # Resolve Host
        target_host = None
        if boot_request.process_restriction.allowed_hosts:
            target_host = boot_request.process_restriction.allowed_hosts[0]

        # Performance Resource Lookup
        resource_reqs = None
        is_perf_app = self.perf_selector in podname.lower()
        if is_perf_app:
            settings: K8sProcessManagerSettings = self.configuration.settings
            host_configs = settings.host_configs

            if not target_host or target_host not in host_configs:
                error_msg = (
                    f"FATAL: Pod '{podname}' is a readout app, but host '{target_host}' "
                    f"is missing from 'settings.host_configs' in k8s-CERN.json."
                )
                self.log.error(error_msg)
                raise RuntimeError(error_msg)

            self.log.info(f"Applying hardware profile for {target_host} to {podname}")
            h_config = host_configs[target_host]
            resource_reqs = client.V1ResourceRequirements(
                limits=h_config.get("limits"), requests=h_config.get("requests")
            )

        # Lifecycle Hooks
        lifecycle_hook = None
        if self._stops_with_sigquit(podname, tree_labels["role." + self.drunc_label]):
            self.log.debug(
                f"'{podname}' identified as a C++ app, adding preStop hook with SIGQUIT."
            )
            shutdown_command = "kill -QUIT 1"
            lifecycle_hook = client.V1Lifecycle(
                pre_stop=client.V1LifecycleHandler(
                    _exec=client.V1ExecAction(
                        command=["/bin/sh", "-c", shutdown_command]
                    )
                )
            )

        # Log Redirection
        log_file_path = boot_request.process_description.process_logs_path
        log_redirect_cmd = (
            f"exec > >(tee -a {log_file_path}) 2>&1;" if log_file_path else ""
        )

        if self._is_local_connection_server(tree_labels, podname):
            # LCS (gunicorn) needs a shell trap to handle SIGTERM grace
            final_command_args = (
                f"{log_redirect_cmd} "
                f"trap 'kill -KILL $child; wait $child; exit 0' TERM QUIT; "
                f"{main_command_chain} & child=$!; wait $child"
            )
        else:
            final_command_args = f"{log_redirect_cmd} {main_command_chain}"

        # Security Context
        security_context = client.V1SecurityContext(
            run_as_user=os.getuid(), run_as_group=os.getgid()
        )
        if is_perf_app:
            security_context.privileged = True
            security_context.capabilities = client.V1Capabilities(add=["IPC_LOCK"])

        container_ports = []
        if (
            self._is_local_connection_server(tree_labels, podname)
            and lcs_port is not None
        ):
            container_ports.append(
                client.V1ContainerPort(container_port=lcs_port, name="http-port")
            )

        return client.V1Container(
            name=podname,
            image=pod_image,
            command=["/bin/bash", "-c"],
            args=[final_command_args],
            env=self._build_container_env(boot_request, tree_labels),
            lifecycle=lifecycle_hook,
            ports=container_ports,
            volume_mounts=container_volume_mounts,
            resources=resource_reqs,
            working_dir=boot_request.process_description.process_execution_directory,
            security_context=security_context,
        )

    def _get_pod_node_selector(
        self, podname: str, restriction: ProcessRestriction
    ) -> dict:
        """
        Build the Kubernetes node selector for a pod based on host restrictions.

        If the boot request specifies allowed hosts, resolves 'localhost' to
        the actual hostname, verifies the target host is available in the
        cluster, and returns a node selector dictionary. Returns an empty
        dictionary if no host restriction is specified.

        Args:
            podname - the name of the pod (used for logging)
            restriction - the ProcessRestriction containing allowed_hosts

        Returns:
            node_selector - a dictionary for the pod spec's nodeSelector field
                            (e.g. {'kubernetes.io/hostname': 'node-01'})
        """
        node_selector = {}
        if restriction.allowed_hosts:
            target_host = restriction.allowed_hosts[0]

            if target_host == "localhost":
                target_host = resolve_localhost_to_hostname(target_host)
                self.log.info(
                    f"Resolved localhost to '{target_host}' for node selection"
                )

            self._verify_host_in_cluster(target_host)

            physical_host = format_hostname(target_host)
            node_selector = {"kubernetes.io/hostname": physical_host}
            self.log.info(
                f"Pod '{podname}' will be scheduled on node '{physical_host}' (from boot request)"
            )
        return node_selector

    def _get_pod_host_aliases(
        self, podname: str, session: str, tree_labels: dict[str, str]
    ) -> list[client.V1HostAlias] | None:
        """
        Build host aliases to redirect localhost to the connection server ClusterIP.

        For non-LCS pods when a local connection server is booted, retrieves the
        connection server's ClusterIP and creates a host alias mapping 'localhost'
        to that IP. This allows pods to reach the connection server via localhost.
        Served from lcs.cluster_ip;
        the retry loop is a fallback for an uncached miss.

        Args:
            podname - the name of the pod (used for logging)
            session - the Kubernetes namespace (session) to look up the service in
            tree_labels - the labels defining the application tree ID and role

        Returns:
            host_aliases - a list containing a single V1HostAlias mapping localhost
                           to the connection server IP, or None if not applicable
        """
        with self._lcs_state_lock:
            lcs = self._lcs_state.get(session)
        if (
            self._is_local_connection_server(tree_labels, podname)
            or lcs is None
            or not lcs.is_booted
        ):
            return None

        connection_server_ip = lcs.cluster_ip
        retry_count = 0
        max_retries = 10
        while not connection_server_ip and retry_count < max_retries:
            connection_server_ip = self._get_connection_server_cluster_ip(session)
            if not connection_server_ip:
                sleep(1)
                retry_count += 1

        if connection_server_ip:
            if connection_server_ip != lcs.cluster_ip:
                with self._lcs_state_lock:
                    if self._lcs_state.get(session) is lcs:
                        lcs.cluster_ip = connection_server_ip
            self.log.info(
                f"Pod '{podname}' will resolve localhost to connection server IP {connection_server_ip}"
            )
            return [
                client.V1HostAlias(ip=connection_server_ip, hostnames=["localhost"])
            ]

        self.log.warning(
            f"Could not get connection server ClusterIP for pod '{podname}'"
        )
        return None

    def _determine_service_type(
        self, podname: str, boot_request: BootRequest, tree_labels: dict[str, str]
    ) -> str:
        """
        Determine the correct Kubernetes service type for a pod.

        Centralizes the service type decision used by both pod creation (for
        hostNetwork configuration) and service creation. The local connection
        server always uses NodePort; the root controller uses NodePort if a
        valid port is extracted from the command, otherwise falls back to
        Headless. All other pods use Headless.

        Args:
            podname - the name of the pod (used for logging)
            boot_request - the boot request to extract port information from
            tree_labels - the labels defining the application tree ID and role

        Returns:
            service_type - either "NodePort" or "Headless"
        """
        if self._is_local_connection_server(tree_labels, podname):
            return "NodePort"

        if self._is_root_controller(tree_labels):
            port = self._extract_port_from_cmd(boot_request)
            if port is not None and port != 0:
                return "NodePort"
            else:
                self.log.warning(
                    f"Root-controller '{podname}' has no port or port is 0; "
                    "falling back to Headless service."
                )
                return "Headless"

        return "Headless"

    def _get_username(self) -> str:
        """
        Resolves the username of the user running the process manager.

        Tries getpass.getuser() first, then falls back to pwd lookup by UID,
        and finally returns the numeric UID as a string if both fail.

        Returns:
            The resolved username string, or the numeric UID as a string on failure.
        """
        try:
            return getpass.getuser()
        except KeyError:
            try:
                import pwd

                return pwd.getpwuid(os.getuid()).pw_name
            except KeyError:
                return str(os.getuid())

    def _build_pod_manifest(
        self,
        podname: str,
        session: str,
        main_container: client.V1Container,
        node_selector: dict,
        host_aliases: list[client.V1HostAlias] | None,
        pod_volumes: list[client.V1Volume],
        extra_labels: dict[str, str] | None = None,
        use_host_network: bool = True,
    ) -> client.V1Pod:
        """
        Assemble the final V1Pod manifest from its component parts.

        Combines the main container, node selector, host aliases, volumes,
        and labels into a complete V1Pod object with the configured
        termination grace period and restart policy.

        Args:
            podname - the name of the pod
            session - the Kubernetes namespace (session) for the pod
            main_container - the pre-built V1Container for the pod
            node_selector - dictionary for node scheduling constraints
            host_aliases - optional list of V1HostAlias entries for DNS overrides
            pod_volumes - list of V1Volume objects to attach to the pod
            extra_labels - optional additional labels to merge into the pod metadata
            use_host_network - whether to enable hostNetwork on the pod (default True)

        Returns:
            pod - the fully assembled V1Pod object ready for creation
        """

        # Get pod labels
        pod_labels = {
            "app": podname,
            f"creator.{self.drunc_label}": self.__class__.__name__,
        }
        if extra_labels:
            pod_labels.update(extra_labels)

        # hugepages permissions
        pod_security_context = client.V1PodSecurityContext(
            run_as_user=os.getuid(), run_as_group=os.getgid(), fs_group=os.getgid()
        )

        return client.V1Pod(
            api_version="v1",
            kind="Pod",
            metadata=self._meta_v1_api(
                name=podname,
                namespace=session,
                labels=pod_labels,
            ),
            spec=self._pod_spec_v1_api(
                node_selector=node_selector,
                host_network=use_host_network,
                termination_grace_period_seconds=self.kill_timeout,
                restart_policy="Never",
                containers=[main_container],
                host_aliases=host_aliases if host_aliases else None,
                volumes=pod_volumes,
                security_context=pod_security_context,
            ),
        )

    def _execute_pod_creation_api(
        self, session: str, podname: str, pod_manifest: client.V1Pod
    ) -> str:
        """
        Attempts to create the pod via the API. On a 409 Conflict, retries with
        polling until restart_cleanup_time is exceeded, but only while the pod
        with that name is being deleted (e.g. the old pod on restart). If a pod
        that is not being deleted has the name, fails straight away.

        Args:
            session - the Kubernetes namespace (session) to create the pod in
            podname - the name of the pod to create
            pod_manifest - the fully assembled V1Pod manifest

        Returns:
            pod_uid - the UID string of the newly created pod

        Raises:
            DruncK8sException - if the name is used by a pod not being deleted,
                or the 409 conflict persists beyond the timeout
            ApiException - if a non-409 API error occurs
        """
        start_time = time()

        while True:
            try:
                created_pod = self._core_v1_api.create_namespaced_pod(
                    session, pod_manifest
                )
                self.log.info(f'Creating pod "{session}.{podname}"')
                return created_pod.metadata.uid

            except self._api_error_v1_api as e:
                if e.status != 409:
                    raise e

                try:
                    existing = self._core_v1_api.read_namespaced_pod(podname, session)
                    being_deleted = existing.metadata.deletion_timestamp is not None
                except self._api_error_v1_api as read_error:
                    # Gone since the create call: retry
                    being_deleted = read_error.status == 404
                if not being_deleted:
                    error_message = (
                        f'Pod "{session}/{podname}" already exists and is not being '
                        "deleted. Cannot create another pod with this name."
                    )
                    self.log.error(error_message)
                    raise DruncK8sException(error_message) from e

                if time() - start_time < self.restart_cleanup_time:
                    sleep(self.restart_cleanup_polling)
                    continue

                error_message = (
                    f"Timeout (>{self.restart_cleanup_time}s) waiting for old pod object "
                    f'"{session}/{podname}" to be fully deleted. Could not restart pod.'
                )
                self.log.error(error_message)
                raise DruncK8sException(error_message) from e

    def _create_associated_service(
        self,
        podname: str,
        session: str,
        pod_uid: str,
        boot_request: BootRequest,
        lcs_port: int | None,
        service_type: str,
        tree_labels: dict[str, str],
    ) -> None:
        """
        Routes to _create_nodeport_service or _create_headless_service based
        on the determined service_type. For NodePort services, handles both
        the local connection server case (using the pre-extracted lcs_port)
        and the root controller case (extracting the port from the boot request).
        Falls back to headless if the root controller port cannot be determined.

        Args:
            podname - the name of the pod (also used as the service name)
            session - the Kubernetes namespace (session) to create the service in
            pod_uid - the UID of the owning pod for the OwnerReference
            boot_request - the boot request (used to extract ports for root controller)
            lcs_port - the port number for the local connectivity service (None if not LCS)
            service_type - either "NodePort" or "Headless"
            tree_labels - the labels defining the application tree ID and role

        Raises:
            DruncK8sException - if LCS service creation is requested but lcs_port is None
        """
        if service_type == "NodePort":
            if self._is_local_connection_server(tree_labels, podname):
                if lcs_port is None:
                    raise DruncK8sException(
                        "LCS service creation failed: port was not extracted."
                    )
                self._create_nodeport_service(
                    podname, session, pod_uid, port=lcs_port, node_port=lcs_port
                )

            elif self._is_root_controller(tree_labels):
                self.log.info(
                    f"'{podname}' is the root controller, checking for NodePort service."
                )
                port = self._extract_port_from_cmd(boot_request)
                if port:
                    self.log.info(f"Extracted port {port} for '{podname}' NodePort.")
                    self._create_nodeport_service(
                        podname, session, pod_uid, port=port, node_port=port
                    )
                else:
                    # This case should be caught by _determine_service_type,
                    # but we handle it just in case.
                    self.log.warning(
                        f"Could not extract port for '{podname}', falling back to headless."
                    )
                    self._create_headless_service(podname, session, pod_uid)

        else:  # service_type == "Headless"
            self._create_headless_service(podname, session, pod_uid)

    def _create_pod(
        self, podname, session, boot_request: BootRequest, tree_labels: dict[str, str]
    ) -> None:
        """
        Orchestrates the full pod creation pipeline: extracts the LCS port if
        applicable, prepares volume mounts, builds the main container manifest,
        determines the service type and hostNetwork setting, constructs the node
        selector and host aliases, assembles the pod manifest, creates the pod
        via the API, and creates the associated service (NodePort or Headless).

        Args:
            podname - the name of the pod to create
            session - the Kubernetes namespace (session) to create the pod in
            boot_request - the boot request defining the executable, environment, and restrictions
            tree_labels - the labels defining the application tree ID and role

        Raises:
            DruncK8sException - if pod or service creation fails for any reason
        """
        try:
            lcs_port = None
            # Early Port Extraction and Per-Session LCS State Setup
            if self._is_local_connection_server(tree_labels, podname):
                lcs_port = self._extract_port_from_cmd(boot_request)
                if lcs_port:
                    lcs = self._lcs_state_for(session)
                    lcs.podname = podname
                    lcs.node_port = lcs_port
                else:
                    raise DruncK8sException(
                        f"Could not extract port for LCS '{podname}'."
                    )

            # Prepare volume mounts
            (
                pod_volumes,
                container_volume_mounts,
            ) = self._get_pod_volumes_and_mounts(boot_request)

            # Build the main container manifest
            main_container = self._build_pod_main_container(
                podname,
                boot_request,
                lcs_port,
                container_volume_mounts,
                tree_labels,
            )

            # Determine service type and hostNetwork requirement
            service_type = self._determine_service_type(
                podname, boot_request, tree_labels
            )
            use_host_network = service_type != "NodePort"

            if not use_host_network:
                self.log.info(
                    f"Disabling hostNetwork for '{podname}' to avoid port conflicts with NodePort service"
                )

            # Node_selector, host_aliases, pod_manifest
            node_selector = self._get_pod_node_selector(
                podname, boot_request.process_restriction
            )
            host_aliases = self._get_pod_host_aliases(podname, session, tree_labels)
            pod_manifest = self._build_pod_manifest(
                podname,
                session,
                main_container,
                node_selector,
                host_aliases,
                pod_volumes,
                extra_labels=tree_labels,
                use_host_network=use_host_network,
            )

            # Execute the pod creation API call
            pod_uid = self._execute_pod_creation_api(session, podname, pod_manifest)
            proc_uuid = tree_labels.get(f"uuid.{self.drunc_label}")
            if proc_uuid:
                self._pod_uid_by_process_uuid[proc_uuid] = pod_uid

            # Create associated service
            self._create_associated_service(
                podname,
                session,
                pod_uid,
                boot_request,
                lcs_port,
                service_type,
                tree_labels,
            )

        except self._api_error_v1_api as e:
            # *other* K8s errors (e.g., 400, 403, 500)
            error_message = f'Couldn\'t create resources for pod "{session}.{podname}". Reason: {e.reason}. Kubernetes API Error: ({e.status})'
            self.log.error(error_message)
            raise DruncK8sException(error_message) from e

        except DruncK8sException:
            # any other DruncK8sException
            raise

        except Exception as e:
            # generic catch-all
            raise DruncK8sException(
                f"Failed to create pod '{session}.{podname}': {e}"
            ) from e

    def _get_connection_server_cluster_ip(self, session: str) -> str:
        """
        Get the ClusterIP of the connection server's Kubernetes Service.

        Reads the named service from the session namespace and returns its
        clusterIP. Returns None if the session has no LCS, the service cannot
        be found, or an API error occurs.

        Args:
            session - the Kubernetes namespace (session) containing the service

        Returns:
            cluster_ip - the ClusterIP string, or None on failure
        """
        with self._lcs_state_lock:
            lcs = self._lcs_state.get(session)
        if lcs is None or lcs.podname is None:
            self.log.warning(
                f"No local connection server registered for session '{session}'"
            )
            return None
        try:
            service = self._core_v1_api.read_namespaced_service(
                name=lcs.podname, namespace=session
            )
            return service.spec.cluster_ip
        except self._api_error_v1_api as e:
            self.log.error(f"Failed to get connection server service IP: {e}")
            return None

    def _extract_port_from_cmd(self, boot_request) -> int | None:
        """
        Parses the boot request's command arguments to find a port.

        It must cover Gunicorn (hardcoded and env var) and drunc-controller.
        Checks for gunicorn --bind syntax (both hardcoded ports and environment
        variable references), drunc-controller --port syntax, and drunc-controller
        -c grpc://host:port syntax.

        Args:
            boot_request: The BootRequest containing executable_and_arguments to parse.

        Returns:
            The extracted port as an integer, or None if no valid port is found.
        """
        # Check all command parts for a port argument
        for e_and_a in boot_request.process_description.executable_and_arguments:
            all_args = [e_and_a.exec] + list(e_and_a.args)
            arg_str = " ".join(all_args)

            # Check for gunicorn bind syntax (for local-connection-server)
            if "gunicorn" in arg_str:
                match_hardcoded = re.search(r"(-b|--bind)[\s=]+[\w\.]+:(\d+)", arg_str)

                if match_hardcoded:
                    port = int(match_hardcoded.group(2))
                    if port != 0:
                        self.log.info(
                            f"Extracted hardcoded gunicorn port {port} from command."
                        )
                        return port

                # Match environment variable port: e.g., --bind=0.0.0.0:${CONNECTION_PORT}
                match_var = re.search(r"(-b|--bind)[\s=]+[\w\.]+:\$\{(\w+)\}", arg_str)

                if match_var:
                    var_name = match_var.group(2)
                    # Look up the value in the environment variables
                    port_val = boot_request.process_description.env.get(var_name)

                    if port_val is not None:
                        try:
                            port = int(port_val)
                            if port != 0:
                                self.log.info(
                                    f"Extracted gunicorn port {port} from environment variable '{var_name}'."
                                )
                                return port
                        except ValueError:
                            self.log.error(
                                f"Environment variable '{var_name}' ('{port_val}') is not an integer port."
                            )
                    else:
                        self.log.warning(
                            f"Extracted port variable '{var_name}' but it was not found in environment map."
                        )

            # Check for drunc-controller --port syntax (unchanged)
            if "controller" in arg_str:
                match = re.search(r"--port[\s=]+(\d+)", arg_str)
                if match:
                    port = int(match.group(1))
                    if port != 0:
                        self.log.info(
                            f"Extracted drunc-controller port {port} from command."
                        )
                        return port

            # Check for drunc-controller -c grpc://... syntax (unchanged)
            if "controller" in arg_str:
                match = re.search(r"-c\s+[\"\']?grpc:\/\/[^:]+:(\d+)[\"\']?", arg_str)
                if match:
                    port = int(match.group(1))
                    if port != 0:
                        self.log.info(
                            f"Extracted drunc-controller gRPC port {port} from command."
                        )
                        return port
                    else:
                        self.log.warning(
                            "Controller gRPC port is 0, cannot create NodePort."
                        )

        return None

    def _get_process_uid(
        self, query: ProcessQuery, order_by: str = "random"
    ) -> list[str]:
        """
        Finds process UUIDs matching a query.

        Delegates to the shared ProcessManager._match_processes_against_query

        Args:
            query: A ProcessQuery protobuf with optional uuids, names, session, and user
                filters. An empty query matches all processes.
            order_by: Sort order - "random" (default, unsorted), "leaf_first"
                (deepest tree_id first), or "root_first".

        Returns:
            A list of UUID strings matching the query, in the requested order.
        """
        with self.boot_request_lock:
            boot_request_snapshot = dict(self.boot_request)

        return self._match_processes_against_query(
            query=query,
            available_uuids=list(boot_request_snapshot.keys()),
            boot_request_dict=boot_request_snapshot,
            order_by=order_by,
        )

    def _logs_impl(self, log_request: LogRequest) -> LogLines:
        """
        Handles the 'logs' command.

        Resolves the target process from the query, retrieves the pod's log tail
        from the Kubernetes API, and returns the lines.

        Args:
            log_request: A LogRequest protobuf containing the query to identify the
                process and how_far (number of tail lines to retrieve).

        Returns:
            A LogLines protobuf containing the process UUID and its log lines.
        """
        uuids = self._get_process_uid(log_request.query)
        uuid = self._ensure_one_process(uuids)
        podname = self.boot_request[uuid].process_description.metadata.name
        session = self.boot_request[uuid].process_description.metadata.session
        try:
            logs = self._core_v1_api.read_namespaced_pod_log(
                podname, session, tail_lines=log_request.how_far or 100
            )
            return LogLines(
                name=podname, uuid=ProcessUUID(uuid=uuid), lines=logs.splitlines()
            )
        except self._api_error_v1_api as e:
            return LogLines(
                uuid=ProcessUUID(uuid=uuid),
                lines=[f"Could not retrieve logs: {e.reason}"],
            )

        return OutcomeStatus(flag=OutcomeFlag.SUCCESS)

    def _boot_impl(self, boot_request: BootRequest) -> ProcessInstanceList:
        """
        Handles the 'boot' command from the gRPC interface.

        Generates a new UUID and delegates to __boot to create the pod.

        Args:
            boot_request: A BootRequest protobuf defining the process to start.

        Returns:
            A ProcessInstanceList containing a single ProcessInstance for the booted process.
        """
        self.log.debug(f"{self.name} running boot command")
        this_uuid = str(uuid.uuid4())
        process = self.__boot(boot_request, this_uuid)
        return ProcessInstanceList(values=[process])

    def _run_pre_boot_checks(
        self, session: str, podname: str, boot_request: BootRequest
    ) -> None:
        """
        Validates that the session name conforms to Kubernetes RFC1123 label rules.

        Args:
            session: The Kubernetes namespace (session) name to validate.
            podname: The name of the pod to boot (reserved for future checks).
            boot_request: The BootRequest protobuf (reserved for future checks).

        Raises:
            DruncK8sNamespaceException: If the session name is not a valid RFC1123 label.
        """
        if not validate_k8s_session_name(session):
            raise DruncK8sNamespaceException(
                f'Invalid session/namespace name "{session}". Must match RFC1123 label: '
                "lowercase alphanumeric or '-', start/end with alphanumeric, max 63 chars."
            )

    def _wait_for_pod_api_ready(
        self, podname: str, session: str, timeout: float
    ) -> str:
        """
        Polls the pod status at pod_status_check_sleep intervals until the pod's
        phase is 'Running' and its 'Ready' condition is 'True', or the timeout
        is exceeded.

        Args:
            podname: The name of the pod to wait for.
            session: The Kubernetes namespace (session) containing the pod.
            timeout: Maximum number of seconds to wait before raising an exception.

        Returns:
            The node_name string where the pod is running on success.

        Raises:
            DruncK8sException: If the pod does not become API Ready within the timeout.
        """
        self.log.info(
            f"Stage 1: Waiting for '{podname}' pod to be Running and Ready..."
        )
        start_time = time()

        while time() - start_time < timeout:
            try:
                pod_status = self._core_v1_api.read_namespaced_pod_status(
                    podname, session
                )
                if pod_status.status.phase == "Running":
                    is_ready = False
                    if pod_status.status.conditions:
                        for condition in pod_status.status.conditions:
                            if condition.type == "Ready" and condition.status == "True":
                                is_ready = True
                                break

                    if is_ready:
                        node_name = pod_status.spec.node_name
                        self.log.info(
                            f"Stage 1: Pod '{podname}' is API Ready on node {node_name}."
                        )
                        return node_name  # Success!

            except self._api_error_v1_api as e:
                if e.status == 404:
                    # Pod not created yet, this is expected, continue loop
                    pass
                else:
                    # Re-raise other K8s API errors
                    raise e

            sleep(self.pod_status_check_sleep)

        # If we exit the loop, it's a timeout
        raise DruncK8sException(
            f"'{podname}' pod did not become API Ready in {timeout} seconds."
        )

    def _wait_for_nodeport_http_ready(self, url: str, timeout: float) -> None:
        """
        Polls the URL at pod_status_check_sleep intervals using urllib until a
        successful HTTP response is received, or the timeout is exceeded.

        Args:
            url: The full HTTP URL to poll (e.g. 'http://node-01:31000').
            timeout: Maximum number of seconds to wait before raising an exception.

        Raises:
            DruncK8sException: If the URL does not become reachable within the timeout.
        """
        self.log.info(f"Stage 2: Waiting for NodePort {url} to be reachable...")
        start_time = time()

        while time() - start_time < timeout:
            try:
                urllib.request.urlopen(url, timeout=1)
                self.log.info(f"Stage 2: NodePort {url} is now active.")
                return  # Success!
            except (
                urllib.error.URLError,
                ConnectionRefusedError,
                TimeoutError,
                OSError,
            ) as e:
                self.log.debug(f"NodePort not ready yet ({e}), retrying...")
                sleep(self.pod_status_check_sleep)

        raise DruncK8sException(
            f"NodePort {url} did not become reachable in {timeout} seconds."
        )

    def _wait_for_nodeport_tcp_ready(
        self, node_name: str, port: int, timeout: float
    ) -> None:
        """
        Polls the node_name:port combination at pod_status_check_sleep intervals
        using a TCP socket connect until a connection succeeds, or the timeout
        is exceeded.

        Args:
            node_name: The hostname of the Kubernetes node to connect to.
            port: The NodePort number to test connectivity on.
            timeout: Maximum number of seconds to wait before raising an exception.

        Raises:
            DruncK8sException: If the NodePort does not become reachable within the timeout.
        """
        self.log.info(
            f"Stage 2: Waiting for NodePort {node_name}:{port} to be reachable..."
        )
        start_time = time()

        while time() - start_time < timeout:
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                    sock.settimeout(self.socket_retry_timeout)
                    result = sock.connect_ex((node_name, port))

                    if result == 0:
                        self.log.info(
                            f"Stage 2: NodePort {node_name}:{port} is active (TCP connect success)."
                        )
                        return
                    else:
                        self.log.debug(
                            f"NodePort {node_name}:{port} not ready yet (socket error {result}), retrying..."
                        )

            except socket.gaierror as e:
                self.log.warning(
                    f"Failed to resolve hostname '{node_name}': {e}. Retrying..."
                )
            except Exception as e:
                self.log.debug(
                    f"NodePort not ready yet (Socket error: {e}), retrying..."
                )

            sleep(self.pod_status_check_sleep)

        raise DruncK8sException(
            f"NodePort {node_name}:{port} did not become reachable in {timeout} seconds."
        )

    def _wait_for_lcs_readiness(self, podname: str, session: str) -> None:
        """
        Perform a two-stage blocking wait for the Local Connection Server to be fully ready.

        Stage 1: waits for the pod to be Running and Ready in the Kubernetes API.
        Stage 2: waits for the NodePort to be externally reachable via HTTP.
        Sets _lcs_state[session].is_booted to True on success.

        Args:
            podname - the name of the LCS pod to wait for
            session - the Kubernetes namespace (session) of the pod

        Raises:
            DruncK8sException - if either stage times out
        """
        self.log.info(f"Waiting for LCS '{podname}' to be fully ready...")

        # --- STAGE 1: Wait for Pod to be Running/Ready in K8s API ---
        node_name = self._wait_for_pod_api_ready(
            podname, session, self.pod_ready_timeout
        )

        # --- STAGE 2: Wait for NodePort to be externally reachable (using HTTP urllib) ---
        lcs = self._lcs_state_for(session)
        url = f"http://{node_name}:{lcs.node_port}"

        self._wait_for_nodeport_http_ready(url, self.service_startup_timeout)

        # Cached for speedup
        cluster_ip = self._get_connection_server_cluster_ip(session)

        with self._lcs_state_lock:
            # Re-check the entry still exists: the watcher may have popped it
            # if the pod died in the narrow window between stage 2 succeeding
            # and this assignment.
            if self._lcs_state.get(session) is lcs:
                lcs.is_booted = True
                lcs.cluster_ip = cluster_ip
        self.log.info(f"Connection server '{podname}' is fully ready.")

    def _wait_for_controller_readiness(
        self, podname: str, session: str, boot_request: BootRequest
    ) -> None:
        """
        Perform a two-stage blocking wait for the Drunc Controller to be fully ready.

        Stage 1: waits for the pod to be Running and Ready in the Kubernetes API
        (up to pod_ready_timeout seconds).
        Stage 2: waits for the NodePort to be reachable via TCP socket connection
        (up to service_startup_timeout seconds).

        Args:
            podname - the name of the controller pod to wait for
            session - the Kubernetes namespace (session) of the pod
            boot_request - the boot request used to extract the controller port

        Raises:
            DruncK8sException - if the port is 0 or missing, or if either stage times out
        """
        self.log.info(
            f"Waiting for controller '{podname}' (NodePort) to become ready..."
        )

        controller_port = self._extract_port_from_cmd(boot_request)
        if not controller_port or controller_port == 0:
            raise DruncK8sException(
                f"Cannot wait for '{podname}', port is 0 or missing."
            )

        # --- STAGE 1: Wait for Pod to be Running/Ready in K8s API ---
        node_name = self._wait_for_pod_api_ready(
            podname, session, self.pod_ready_timeout
        )

        # --- STAGE 2: Wait for NodePort to be externally reachable (using TCP socket) ---
        self._wait_for_nodeport_tcp_ready(
            node_name, controller_port, self.service_startup_timeout
        )

        self.log.info(f"Drunc controller '{podname}' is fully ready.")

    def __boot(self, boot_request: BootRequest, uuid: str) -> ProcessInstance:
        """
        Internal boot method for creating a pod and waiting for critical services.

        Orchestrates the full boot sequence: determines tree labels and roles
        runs pre-boot validation, prepares the namespace, stores the
        boot request, creates the pod and its service, and performs blocking
        readiness waits for the LCS or root controller if applicable.

        Args:
            boot_request - the BootRequest protobuf defining the process to start
            uuid - the UUID string to assign to this process

        Returns:
            process_instance - a ProcessInstance protobuf with RUNNING status
        """
        session = boot_request.process_description.metadata.session
        podname = boot_request.process_description.metadata.name
        tree_labels = self._get_tree_labels(
            boot_request.process_description.metadata.tree_id, podname, boot_request
        )

        tree_labels[f"uuid.{self.drunc_label}"] = uuid

        # Temporary hack while resource management is under development: the hostname
        # from the boot request is used as-is (no format_hostname normalization).
        # When resource management is ready, restore the original logic below and
        # remove this comment block:
        # hostname = format_hostname(boot_request.process_description.metadata.hostname)
        # boot_request.process_description.metadata.hostname = hostname

        # Pre-checks (Session validation, NodePort collision)
        self._run_pre_boot_checks(session, podname, boot_request)

        # Resource Creation (Namespace, Pod, Labels)
        self._prepare_namespace(session)
        with self.boot_request_lock:
            self.boot_request[uuid] = BootRequest()
            self.boot_request[uuid].CopyFrom(boot_request)
            # Ignore watch events for this process until its new pod exists, so
            # a late event from the pod being replaced on restart is not counted
            self._pod_uid_by_process_uuid[uuid] = None
        # Restart reuses the UUID: a leftover "expected dead" entry would stop
        # an unexpected death of the new pod from being reported through ERS
        with self.dead_process_lock:
            self.expected_dead_applications.pop(uuid, None)

        try:
            self._create_pod(podname, session, boot_request, tree_labels)
        except Exception:
            # No pod: don't leave an entry that ps would show as DEAD. A
            # restart keeps its killed entry, so it can be retried.
            if self._pod_uid_by_process_uuid.get(uuid) is None:
                self._untrack(uuid)
            raise
        self._forget_older_processes_with_same_name(session, podname, uuid)
        # Same wording as the SSH process manager
        self.log.info(f"Booted '{podname}' from session '{session}' with UUID {uuid}")

        # Special handling and blocking wait for critical processes
        if self._is_local_connection_server(tree_labels, podname):
            self._wait_for_lcs_readiness(podname, session)
        elif self._is_root_controller(tree_labels):
            self._wait_for_controller_readiness(podname, session, boot_request)

        # Post-Process
        pd, pr, pu = (
            ProcessDescription(),
            ProcessRestriction(),
            ProcessUUID(uuid=uuid),
        )
        pd.CopyFrom(boot_request.process_description)
        pr.CopyFrom(boot_request.process_restriction)

        return ProcessInstance(
            process_description=pd,
            process_restriction=pr,
            status_code=ProcessInstance.StatusCode.RUNNING,
            uuid=pu,
        )

    def _ps_impl(self, query: ProcessQuery) -> ProcessInstanceList:
        """
        Handles the 'ps' command.

        Queries matching process UUIDs, fetches their current pod status from
        the Kubernetes API, and builds a list of ProcessInstance entries with
        the live status code, return code, and hostname.

        Args:
            query: A ProcessQuery protobuf specifying which processes to list.

        Returns:
            A ProcessInstanceList containing a ProcessInstance for each matched process,
            with status set to RUNNING or DEAD and optional return_code.
        """
        queried_uuids = self._get_process_uid(query)
        if not queried_uuids:
            return ProcessInstanceList(values=[])

        pod_list = None
        if query.session:
            pod_list = self._core_v1_api.list_namespaced_pod(
                namespace=query.session,
                label_selector=self._get_creator_label_selector(),
            )
        else:
            pod_list = self._core_v1_api.list_pod_for_all_namespaces(
                label_selector=self._get_creator_label_selector()
            )

        uuid_to_pod = {
            p.metadata.labels.get(f"uuid.{self.drunc_label}"): p for p in pod_list.items
        }
        ret = []
        for proc_uuid in queried_uuids:
            if proc_uuid not in self.boot_request:
                continue
            pod = uuid_to_pod.get(proc_uuid)
            status_code = ProcessInstance.StatusCode.RUNNING
            return_code = None
            if not pod:
                status_code = ProcessInstance.StatusCode.DEAD
            elif pod.status.phase in ["Succeeded", "Failed"]:
                status_code = ProcessInstance.StatusCode.DEAD
                if (
                    pod.status.container_statuses
                    and pod.status.container_statuses[0].state.terminated
                ):
                    return_code = pod.status.container_statuses[
                        0
                    ].state.terminated.exit_code

            pd, pr, pu = (
                ProcessDescription(),
                ProcessRestriction(),
                ProcessUUID(uuid=proc_uuid),
            )
            pd.CopyFrom(self.boot_request[proc_uuid].process_description)
            pr.CopyFrom(self.boot_request[proc_uuid].process_restriction)

            if pod and pod.spec and pod.spec.node_selector:
                pd.metadata.hostname = pod.spec.node_selector.get(
                    "kubernetes.io/hostname"
                )

            ret.append(
                ProcessInstance(
                    process_description=pd,
                    process_restriction=pr,
                    status_code=status_code,
                    return_code=return_code,
                    uuid=pu,
                )
            )
        return ProcessInstanceList(values=ret)

    def _restart_impl(self, query: ProcessQuery) -> ProcessInstanceList:
        """
        Handles the 'restart' command.

        Kills each matched process and re-boots it under the same process UUID
        using the original boot request. If the old pod object is not fully gone yet, pod
        creation retries on 409 Conflict (see _execute_pod_creation_api).
        Failed restarts are included in the result with DEAD status.

        Args:
            query: A ProcessQuery specifying which processes to restart.

        Returns:
            A ProcessInstanceList containing a ProcessInstance for each process,
            with RUNNING status on success or DEAD status on failure.

        Raises:
            DruncK8sPodException: If no processes match the query.
        """
        # Tracked processes, and processes stopped with 'kill'
        with self.boot_request_lock:
            restartable = {**self._killed_boot_requests, **self.boot_request}
        uuids = self._match_processes_against_query(
            query, list(restartable), restartable
        )
        if not uuids:
            raise DruncK8sPodException("No processes found matching the query.")

        ret = []
        for u in uuids:
            br = restartable[u]
            meta = br.process_description.metadata
            self.log.info(f"Restarting {meta.name} in session {meta.session}")
            try:
                # Kill the existing process, if still tracked (blocks until the
                # pod is confirmed gone); it is then kept as killed
                if u in self.boot_request:
                    self._kill_impl(ProcessQuery(uuids=[ProcessUUID(uuid=u)]))

                # Boot the new process; its killed entry is dropped only once
                # the pod is created, so a failed restart can be retried
                ret.append(self.__boot(br, u))

            except Exception as e:
                self.log.error(f"Restart failed for UUID {u}: {e!s}")
                ret.append(self._dead_instance(u, br))

        return ProcessInstanceList(values=ret)

    def _kill_pod(
        self, podname, session, pod_uid: str | None, grace_period_seconds=None
    ) -> None:
        """
        Deletes a process's pod, identified by its name and Kubernetes UID.

        The UID precondition makes sure only this pod object is deleted, never
        a newer pod with the same name. Does nothing if pod_uid is None (no pod
        was created). Silently ignores 404 (pod already deleted) and 409 (a
        newer pod has this name).

        Args:
            podname: The name of the pod to delete.
            session: The Kubernetes namespace (session) containing the pod.
            pod_uid: The pod's Kubernetes UID, from _pod_uid_by_process_uuid.
            grace_period_seconds: Optional override for the termination grace period
                in seconds. None uses the pod's configured default.

        Raises:
            DruncK8sException: If any other API error occurs during deletion.
        """
        if pod_uid is None:
            return
        try:
            self._core_v1_api.delete_namespaced_pod(
                name=podname,
                namespace=session,
                grace_period_seconds=grace_period_seconds,
                body=client.V1DeleteOptions(
                    preconditions=client.V1Preconditions(uid=pod_uid)
                ),
            )
        except self._api_error_v1_api as e:
            if e.status not in (404, 409):
                raise DruncK8sException(
                    f"Failed to delete pod '{session}.{podname}': {e}"
                )

    def _pod_deleted(self, podname: str, session: str) -> bool:
        """
        Directly checks the K8s API for whether a pod object has been fully deleted.

        Used as a fallback when the watch stream may have missed the pod's
        termination event, so kill_and_wait does not have to sit out
        the full timeout for a pod that is already gone.

        Args:
            podname: The name of the pod to check.
            session: The Kubernetes namespace (session) containing the pod.

        Returns:
            True if the pod no longer exists (404), False if it still exists
            or the check itself failed.
        """
        try:
            self._core_v1_api.read_namespaced_pod_status(podname, session)
            return False
        except self._api_error_v1_api as e:
            if e.status == 404:
                return True
            self.log.error(
                f"Error checking pod {session}.{podname} for fallback deletion check: {e}"
            )
            return False

    def _kill_impl(self, query: ProcessQuery) -> ProcessInstanceList:
        """
        Handle the 'kill' gRPC command with staged, role-based shutdown.

        Performs an ordered shutdown of matched processes by their role labels:
        unknown → application → segment-controller → root-controller →
        infrastructure-applications. Segment-controllers are further split
        by tree-id depth, shutting down the deepest first (leaves before
        parents). Each stage issues delete requests and blocks until the
        watcher thread confirms all pods in that stage have terminated
        (or a timeout is reached). After all pods are killed, deletes the
        managed namespaces that no tracked or killed process uses any more.

        Processes killed by name or uuid are kept in _killed_boot_requests so
        'restart' can boot them again. If the whole session is terminated (a
        kill with no names and no uuids, e.g. terminate or the unified shell's
        terminate), nothing is kept, and the processes killed earlier in that
        session are forgotten.

        With query.crash, simulates a crash as the SSH process manager does: the
        pods are force-deleted (grace period 0, no staged shutdown) and the
        processes stay tracked, so ps shows them DEAD until 'flush'.

        Args:
            query - a ProcessQuery specifying which processes to kill

        Returns:
            process_list - a ProcessInstanceList with DEAD status and exit codes
                           for all terminated processes
        """
        if query.crash:
            ret = []
            for proc_uuid in self._get_process_uid(query):
                br = self.boot_request.get(proc_uuid)
                if br is None:
                    continue
                meta = br.process_description.metadata
                self.log.info(
                    f'Simulating crash of "{meta.session}/{meta.name}" (UUID '
                    f"{proc_uuid}): force-deleting its pod, no cleanup."
                )
                self._kill_pod(
                    meta.name,
                    meta.session,
                    self._pod_uid_by_process_uuid.get(proc_uuid),
                    grace_period_seconds=0,
                )
                ret.append(self._dead_instance(proc_uuid, br))
            return ProcessInstanceList(values=ret)

        keep_for_restart = bool(query.names or query.uuids)
        if not keep_for_restart:
            self._forget_killed(query)

        # Get all UUIDs
        targeted_uuids = set(self._get_process_uid(query))
        if not targeted_uuids:
            # Forgetting killed processes may have left a namespace unused
            self._delete_unused_namespaces()
            return ProcessInstanceList(values=[])

        self.log.info(
            f"Starting staged termination for {len(targeted_uuids)} process(es)..."
        )

        # Define the blocking kill_and_wait helper
        def kill_and_wait(uuids, grace_period=None) -> None:
            if not uuids:
                return
            action = (
                "Forcing termination of"
                if grace_period == 0
                else "Gracefully terminating"
            )
            self.log.info(f"{action} {len(uuids)} process(es)...")

            for proc_uuid in uuids:
                self.add_process_to_expected_dead_processes(proc_uuid)

            remaining_uuids = set(uuids)
            batch_event = threading.Event()
            with self._pending_deletion_lock:
                for proc_uuid in uuids:
                    self._pending_deletion_batches[proc_uuid] = (
                        remaining_uuids,
                        batch_event,
                    )

            for proc_uuid in uuids:
                if proc_uuid not in self.boot_request:
                    continue  # Sanity check
                pd = self.boot_request[proc_uuid].process_description
                self.log.info(
                    f'Killing pod "{pd.metadata.session}/{pd.metadata.name}" (UUID {proc_uuid})'
                )
                self._kill_pod(
                    pd.metadata.name,
                    pd.metadata.session,
                    self._pod_uid_by_process_uuid.get(proc_uuid),
                    grace_period_seconds=grace_period,
                )

            wait_timeout = (
                self.kill_timeout if grace_period is None else grace_period + 5
            )

            # Fallback poll
            deadline = time() + wait_timeout
            fallback_check_interval = min(
                self.kill_watch_fallback_poll_interval, wait_timeout
            )
            while remaining_uuids and time() < deadline:
                remaining_wait = max(
                    0.0, min(fallback_check_interval, deadline - time())
                )
                if batch_event.wait(timeout=remaining_wait):
                    break

                with self._pending_deletion_lock:
                    pending_snapshot = list(remaining_uuids)

                for proc_uuid in pending_snapshot:
                    if proc_uuid not in self.boot_request:
                        continue
                    pd = self.boot_request[proc_uuid].process_description
                    if not self._pod_deleted(pd.metadata.name, pd.metadata.session):
                        continue

                    # Re-check: the watcher may have confirmed it while we
                    # were making the network call above.
                    with self._pending_deletion_lock:
                        still_pending = proc_uuid in remaining_uuids
                    if not still_pending:
                        continue

                    self.log.warning(
                        f'Watch missed termination event for "{pd.metadata.session}.'
                        f'{pd.metadata.name}" (UUID {proc_uuid}); confirming directly.'
                    )
                    self.notify_termination(
                        proc_uuid, -1, "PodDeleted", pd.metadata.session
                    )

            with self._pending_deletion_lock:
                unconfirmed = set(remaining_uuids)
                # Drop leftover entries so unconfirmed uuids don't linger.
                for proc_uuid in unconfirmed:
                    self._pending_deletion_batches.pop(proc_uuid, None)

            # Same wording and level as the SSH process manager
            for proc_uuid in unconfirmed:
                if proc_uuid not in self.boot_request:
                    continue
                meta = self.boot_request[proc_uuid].process_description.metadata
                self.log.info(
                    f"Process '{meta.name}' (session: '{meta.session}', user: "
                    f"'{meta.user}') did not terminate within timeout of "
                    f"{wait_timeout} seconds."
                )

        # Execute staged shutdown. Role and tree-id of each targeted process
        # that still has a pod, read from its pod's labels
        uuid_label_key = f"uuid.{self.drunc_label}"
        role_label_key = f"role.{self.drunc_label}"
        tree_id_label_key = f"tree-id.{self.drunc_label}"
        try:
            pod_list = self._core_v1_api.list_pod_for_all_namespaces(
                label_selector=self._get_creator_label_selector()
            )
            stage_info = {
                labels[uuid_label_key]: (
                    labels.get(role_label_key, "unknown"),
                    labels.get(tree_id_label_key, ""),
                )
                for labels in (p.metadata.labels or {} for p in pod_list.items)
                if labels.get(uuid_label_key) in targeted_uuids
            }
        except self._api_error_v1_api as e:
            # Stage every targeted process from its boot request instead (the
            # labels were set from it at boot), so no pod is left running
            # untracked; processes without a pod are confirmed by the fallback
            # poll in kill_and_wait
            self.log.error(
                f"Could not list pods for kill operation: {e}. Using the boot "
                "requests to order the shutdown."
            )
            with self.boot_request_lock:
                stage_info = {
                    u: (
                        compute_role_from_boot_request(br),
                        br.process_description.metadata.tree_id,
                    )
                    for u, br in self.boot_request.items()
                    if u in targeted_uuids
                }

        # Map processes by role; for segment-controllers, also track the
        # tree-id depth per uuid
        pods_by_role: dict[str, list[str]] = {
            role: [] for role in PROCESS_SHUTDOWN_ORDERING
        }
        segment_controller_depths: dict[str, int] = {}
        for proc_uuid, (role, tree_id) in stage_info.items():
            if role not in pods_by_role:
                role = "unknown"
            pods_by_role[role].append(proc_uuid)
            if role == "segment-controller":
                depth = tree_id.count(".") if tree_id else 0
                segment_controller_depths[proc_uuid] = depth

        # Kill in stages using our sorted lists
        for role in PROCESS_SHUTDOWN_ORDERING:
            uuids_in_step = pods_by_role[role]
            if not uuids_in_step:
                continue

            if role == "segment-controller":
                # Group segment-controllers by depth and kill deepest first
                by_depth: dict[int, list[str]] = {}
                for proc_uuid in uuids_in_step:
                    depth = segment_controller_depths.get(proc_uuid, 0)
                    by_depth.setdefault(depth, []).append(proc_uuid)

                for depth in sorted(by_depth.keys(), reverse=True):
                    depth_uuids = by_depth[depth]
                    self.log.info(
                        f"--- Termination of role '{role}' at depth {depth} "
                        f"({len(depth_uuids)} pod(s)) ---"
                    )
                    kill_and_wait(depth_uuids)  # This call is blocking
                    self.log.info(
                        f"--- Shutdown stage: Role '{role}' at depth {depth} complete ---"
                    )
            else:
                self.log.info(
                    f"--- Termination of role '{role}' ({len(uuids_in_step)} pod(s)) ---"
                )
                kill_and_wait(uuids_in_step)  # This call is blocking
                # Same wording as the SSH process manager
                self.log.info(f"--- Shutdown stage: Role '{role}' complete ---")

        # Finalize and clean up
        final_ret = []
        for proc_uuid in targeted_uuids:
            return_code = self.final_exit_codes.get(proc_uuid, -1)
            killed_br, _ = self._untrack(proc_uuid)
            if killed_br is None:
                continue
            final_ret.append(self._dead_instance(proc_uuid, killed_br, return_code))
            if keep_for_restart:
                with self.boot_request_lock:
                    self._killed_boot_requests[proc_uuid] = killed_br

        self._delete_unused_namespaces()
        return ProcessInstanceList(values=final_ret)

    def _delete_unused_namespaces(self) -> None:
        """
        Deletes each managed namespace (session) that no process uses any
        more: none tracked, and none kept for 'restart' after 'kill'. A
        namespace with killed processes is kept, so restarting them does not
        have to wait for it to be deleted and created again.
        """
        with self.boot_request_lock:
            in_use = {
                br.process_description.metadata.session
                for br in [
                    *self.boot_request.values(),
                    *self._killed_boot_requests.values(),
                ]
            }
        for session in self.managed_sessions - in_use:
            self.log.info(f'Session "{session}" is empty, deleting namespace.')
            try:
                self._core_v1_api.delete_namespace(session)
            except self._api_error_v1_api as e:
                if e.status != 404:
                    self.log.warning(f"Failed to delete namespace '{session}': {e}")
                    continue
            self.managed_sessions.discard(session)
            with self._lcs_state_lock:
                self._lcs_state.pop(session, None)

    def _terminate_impl(self) -> ProcessInstanceList:
        """
        Handles the 'terminate' command, killing all known processes.

        Issues a kill command matching all process names ('.*') to shut down
        every tracked process. If no processes are tracked, returns an empty list.

        Returns:
            A ProcessInstanceList containing DEAD-status entries for all terminated
            processes, or an empty list if there were no processes to terminate.
        """
        self.log.info("Terminating")
        # An empty query matches every process, and also forgets killed ones
        return self._kill_impl(ProcessQuery())

    def _forget_killed(self, query: ProcessQuery) -> dict[str, BootRequest]:
        """
        Removes the killed processes matching the query from
        _killed_boot_requests, so they can no longer be restarted.

        Args:
            query: A ProcessQuery selecting the killed processes to forget.

        Returns:
            The removed boot requests, keyed by process UUID.
        """
        with self.boot_request_lock:
            return {
                u: self._killed_boot_requests.pop(u)
                for u in self._match_processes_against_query(
                    query, list(self._killed_boot_requests), self._killed_boot_requests
                )
            }

    @staticmethod
    def _dead_instance(
        proc_uuid: str, br: BootRequest, return_code: int | None = None
    ) -> ProcessInstance:
        """
        Builds a DEAD ProcessInstance for a process from its boot request.

        Args:
            proc_uuid: The process UUID.
            br: The process's boot request.
            return_code: The exit code, if known.

        Returns:
            The ProcessInstance, with DEAD status.
        """
        return ProcessInstance(
            process_description=br.process_description,
            process_restriction=br.process_restriction,
            status_code=ProcessInstance.StatusCode.DEAD,
            return_code=return_code,
            uuid=ProcessUUID(uuid=proc_uuid),
        )

    def _untrack(self, proc_uuid: str) -> tuple[BootRequest | None, str | None]:
        """
        Stops tracking a process: removes its boot request and everything
        recorded about its pod (UID, exit code, expected death).

        Args:
            proc_uuid: The process UUID.

        Returns:
            The removed boot request (None if the process was not tracked)
            and the UID of its pod (None if no pod was created).
        """
        with self.boot_request_lock:
            br = self.boot_request.pop(proc_uuid, None)
            pod_uid = self._pod_uid_by_process_uuid.pop(proc_uuid, None)
            self.final_exit_codes.pop(proc_uuid, None)
        with self._pending_deletion_lock:
            self._notified_pod_uids.discard(pod_uid)
        with self.dead_process_lock:
            self.expected_dead_applications.pop(proc_uuid, None)
        return br, pod_uid

    def _forget_older_processes_with_same_name(
        self, session: str, name: str, proc_uuid: str
    ) -> None:
        """
        Called once proc_uuid's pod is created: forgets every other process
        with this session and name, however it was stopped (kill by name or
        uuid, kill --crash, a crash), and proc_uuid's own killed entry if it
        was restarted. Restarting, killing or flushing an older one would act
        on the new pod, which has the same name. None of them can be alive:
        pod creation fails with a 409 Conflict while the name is in use.

        Args:
            session: The Kubernetes namespace (session) of the process.
            name: The process (pod) name.
            proc_uuid: The UUID of the process just booted under this name.
        """

        def same_name(br: BootRequest) -> bool:
            meta = br.process_description.metadata
            return meta.session == session and meta.name == name

        with self.boot_request_lock:
            for u, br in list(self._killed_boot_requests.items()):
                if same_name(br):
                    del self._killed_boot_requests[u]
            older = [
                u
                for u, br in self.boot_request.items()
                if u != proc_uuid and same_name(br)
            ]
        for u in older:
            self.log.debug(f'Forgetting dead process "{session}/{name}" (UUID {u})')
            self._untrack(u)

    def _flush_impl(self, query: ProcessQuery) -> ProcessInstanceList:
        """
        Handles the 'flush' command.

        Like the SSH process manager, forgets the dead processes matching the
        query: tracked processes whose pod is gone or has exited (e.g. after
        'kill --crash'), whose leftover pod objects are deleted, and processes
        stopped with 'kill', which can then no longer be restarted.

        Args:
            query: A ProcessQuery specifying which processes to flush.

        Returns:
            A ProcessInstanceList with a DEAD entry for each flushed process.
        """
        # _ps_impl reads the pod states from the Kubernetes API
        dead = [
            pi
            for pi in self._ps_impl(query).values
            if pi.status_code == ProcessInstance.StatusCode.DEAD
        ]
        # As in the SSH process manager, flushed processes are no longer
        # tracked; their leftover pod objects are deleted
        for pi in dead:
            _, pod_uid = self._untrack(pi.uuid.uuid)
            meta = pi.process_description.metadata
            self._kill_pod(meta.name, meta.session, pod_uid, grace_period_seconds=0)

        # A restart that failed after creating its pod leaves the process both
        # tracked and killed: list it once
        flushed = {pi.uuid.uuid for pi in dead}
        dead += [
            self._dead_instance(u, br)
            for u, br in self._forget_killed(query).items()
            if u not in flushed
        ]
        self.log.info(f"Flushed {len(dead)} dead process(es)")
        self._delete_unused_namespaces()
        return ProcessInstanceList(values=dead)
