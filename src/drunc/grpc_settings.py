# see https://github.com/grpc/grpc/blob/v1.74.x/include/grpc/impl/channel_arg_names.h
# for a list of all possible gRPC channel arguments
# gRPC keepalive reference: https://github.com/grpc/grpc/blob/master/doc/keepalive.md


MANAGER_SERVER_GRPC_CONFIG = []
MANAGER_CLIENT_GRPC_CONFIG = []
CONTROLLER_SERVER_GRPC_CONFIG = []
CONTROLLER_CLIENT_GRPC_CONFIG = []

MANAGER_SERVER_GRPC_MAX_WORKERS = 10
CONTROLLER_SERVER_GRPC_MAX_WORKERS = 10

# Name of an optional environment variable for drunc-controller. If set, its
# value (e.g. "grpc://<node>:<port>") is the control address the controller
# registers with the connectivity service, instead of the address it listens on.
# The K8s process manager sets it for the root controller, which listens on its
# pod IP but is reached through its NodePort service.
CONTROLLER_ADVERTISE_ADDRESS_ENV = "DRUNC_CONTROLLER_ADVERTISE_ADDRESS"
