from __future__ import annotations

import inspect
from typing import Dict, Type, cast

import drunc.fsm.exceptions as fsme
from drunc.exceptions import DruncSetupException
from drunc.fsm._protocols import (
    ActionMethodProtocol,
    ConfigurationProtocol,
    FSMActionProtocol,
)
from drunc.fsm.actions.db_run_registry import DBRunRegistry
from drunc.fsm.actions.file_logbook import FileLogbook
from drunc.fsm.actions.file_run_registry import FileRunRegistry
from drunc.fsm.actions.reload_conf import ReloadConf
from drunc.fsm.actions.some_test_action import SomeTestAction
from drunc.fsm.actions.thread_pinning import ThreadPinning
from drunc.fsm.actions.timing.master_send_fl_command import MasterSendFLCommand
from drunc.fsm.actions.trigger_rate_specifier import TriggerRateSpecifier
from drunc.fsm.actions.user_provided_run_number import UserProvidedRunNumber
from drunc.fsm.actions.usvc_elisa_logbook import ElisaLogbook
from drunc.fsm.actions.usvc_provided_run_number import UsvcProvidedRunNumber


class FSMActionFactory:
    _instance: FSMActionFactory | None = None

    def __init__(self) -> None:
        raise DruncSetupException("Call get() instead")


    def _get_functions(self,
                      action: FSMActionProtocol,
                      action_configuration:ConfigurationProtocol,
                      prefix:str) -> Dict[str, ActionMethodProtocol]:
        retr: Dict[str, ActionMethodProtocol] = {}
        for name, method in inspect.getmembers(action):
            if inspect.ismethod(method):
                valid = False
                if action_configuration.method_name :
                    if action_configuration.method_name == name :
                        valid = True

                else :
                    if name.startswith(f"{prefix}_"):
                        valid = True
                if valid :
                    retr[name] = cast(ActionMethodProtocol, method)
        
        return retr

    def _validate_signature(
        self, name: str, method: ActionMethodProtocol, action: str
    ) -> None:
        sig = inspect.signature(method)

        if (
            "kwargs" not in sig.parameters.keys()
            or "_input_data" not in sig.parameters.keys()
            or "_context" not in sig.parameters.keys()
        ):
            raise fsme.InvalidActionMethod(action, name)

        for pname, p in sig.parameters.items():
            if pname in ["_input_data", "_context", "args", "kwargs"]:
                continue

            if p.annotation is inspect._empty:
                raise fsme.MethodSignatureMissingAnnotation(action, name, pname)

    def _validate_action(self,
                         action: FSMActionProtocol,
                         action_configuration: ConfigurationProtocol ) -> None:
        pre_transition = self._get_functions(action, action_configuration, "pre")
        post_transition = self._get_functions(action, action_configuration, "post")

        if not pre_transition and not post_transition:
            raise fsme.InvalidAction(action.name)

        for k, v in pre_transition.items():
            self._validate_signature(k, v, action.name)

        for k, v in post_transition.items():
            self._validate_signature(k, v, action.name)

    def get_action(
        self, action_name: str, action_configuration: ConfigurationProtocol
    ) -> FSMActionProtocol:
        """
        Construct the action interface for the given action name and configuration.

        Args:
            action_name (str): The name of the action to construct.
            configuration (conffwk.dal.FSMaction): The configuration for the action.

        Returns:
            An instance of the action interface corresponding to the given action name.

        Raises:
            fsme.UnknownAction: If the action name is not recognized.
            fsme.InvalidAction: If the constructed action does not have valid pre/post
                transition methods.
        """
        iface: FSMActionProtocol | None = None
        match action_name:
            case "user-provided-run-number":
                iface = UserProvidedRunNumber(action_configuration)
            case "usvc-provided-run-number":
                iface = UsvcProvidedRunNumber(action_configuration)
            case "test-action":
                iface = SomeTestAction(action_configuration)
            case "file-logbook":
                iface = FileLogbook(action_configuration)
            case "elisa-logbook":
                iface = ElisaLogbook()
            case "file-run-registry":
                iface = FileRunRegistry(action_configuration)
            case "db-run-registry":
                iface = DBRunRegistry(action_configuration)
            case "thread-pinning":
                iface = ThreadPinning(action_configuration)
            case "reload-conf":
                iface = ReloadConf(action_configuration)
            case "master-send-fl-command":
                iface = MasterSendFLCommand(action_configuration)
            case "trigger-rate-specifier":
                iface = TriggerRateSpecifier(action_configuration)
            case _:
                raise fsme.UnknownAction(action_name)

        # Validate the constructed action interface to ensure it has valid pre/post
        # transition methods.
        if iface:
            self._validate_action(iface, action_configuration)

        return iface

    @classmethod
    def get(cls: Type[FSMActionFactory]) -> FSMActionFactory:
        if cls._instance is None:
            cls._instance = cls.__new__(cls)

        return cls._instance
