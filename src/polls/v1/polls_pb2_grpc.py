"""Client and server classes corresponding to protobuf-defined services."""
import grpc
import warnings

from polls.v1 import polls_pb2 as polls_dot_v1_dot_polls__pb2

GRPC_GENERATED_VERSION = '1.66.2'
GRPC_VERSION = grpc.__version__
_version_not_supported = False

try:
    from grpc._utilities import first_version_is_lower
    _version_not_supported = first_version_is_lower(GRPC_VERSION, GRPC_GENERATED_VERSION)
except ImportError:
    _version_not_supported = True

if _version_not_supported:
    raise RuntimeError(
        f'The grpc package installed is at version {GRPC_VERSION},'
        + f' but the generated code in polls/v1/polls_pb2_grpc.py depends on'
        + f' grpcio>={GRPC_GENERATED_VERSION}.'
        + f' Please upgrade your grpc module to grpcio>={GRPC_GENERATED_VERSION}'
        + f' or downgrade your generated code using grpcio-tools<={GRPC_VERSION}.'
    )


class PollServiceStub(object):
    """Missing associated documentation comment in .proto file."""

    def __init__(self, channel):
        """Constructor.

        Args:
            channel: A grpc.Channel.
        """
        self.CreatePoll = channel.unary_unary(
                '/polls.v1.PollService/CreatePoll',
                request_serializer=polls_dot_v1_dot_polls__pb2.CreatePollRequest.SerializeToString,
                response_deserializer=polls_dot_v1_dot_polls__pb2.CreatePollResponse.FromString,
                _registered_method=True)
        self.CastVote = channel.unary_unary(
                '/polls.v1.PollService/CastVote',
                request_serializer=polls_dot_v1_dot_polls__pb2.CastVoteRequest.SerializeToString,
                response_deserializer=polls_dot_v1_dot_polls__pb2.CastVoteResponse.FromString,
                _registered_method=True)
        self.GetResults = channel.unary_unary(
                '/polls.v1.PollService/GetResults',
                request_serializer=polls_dot_v1_dot_polls__pb2.GetResultsRequest.SerializeToString,
                response_deserializer=polls_dot_v1_dot_polls__pb2.GetResultsResponse.FromString,
                _registered_method=True)
        self.GetPoll = channel.unary_unary(
                '/polls.v1.PollService/GetPoll',
                request_serializer=polls_dot_v1_dot_polls__pb2.GetPollRequest.SerializeToString,
                response_deserializer=polls_dot_v1_dot_polls__pb2.GetPollResponse.FromString,
                _registered_method=True)
        self.ClosePoll = channel.unary_unary(
                '/polls.v1.PollService/ClosePoll',
                request_serializer=polls_dot_v1_dot_polls__pb2.ClosePollRequest.SerializeToString,
                response_deserializer=polls_dot_v1_dot_polls__pb2.ClosePollResponse.FromString,
                _registered_method=True)


class PollServiceServicer(object):
    """Missing associated documentation comment in .proto file."""

    def CreatePoll(self, request, context):
        """Missing associated documentation comment in .proto file."""
        context.set_code(grpc.StatusCode.UNIMPLEMENTED)
        context.set_details('Method not implemented!')
        raise NotImplementedError('Method not implemented!')

    def CastVote(self, request, context):
        """Missing associated documentation comment in .proto file."""
        context.set_code(grpc.StatusCode.UNIMPLEMENTED)
        context.set_details('Method not implemented!')
        raise NotImplementedError('Method not implemented!')

    def GetResults(self, request, context):
        """Missing associated documentation comment in .proto file."""
        context.set_code(grpc.StatusCode.UNIMPLEMENTED)
        context.set_details('Method not implemented!')
        raise NotImplementedError('Method not implemented!')

    def GetPoll(self, request, context):
        """Missing associated documentation comment in .proto file."""
        context.set_code(grpc.StatusCode.UNIMPLEMENTED)
        context.set_details('Method not implemented!')
        raise NotImplementedError('Method not implemented!')

    def ClosePoll(self, request, context):
        """Missing associated documentation comment in .proto file."""
        context.set_code(grpc.StatusCode.UNIMPLEMENTED)
        context.set_details('Method not implemented!')
        raise NotImplementedError('Method not implemented!')


def add_PollServiceServicer_to_server(servicer, server):
    rpc_method_handlers = {
            'CreatePoll': grpc.unary_unary_rpc_method_handler(
                    servicer.CreatePoll,
                    request_deserializer=polls_dot_v1_dot_polls__pb2.CreatePollRequest.FromString,
                    response_serializer=polls_dot_v1_dot_polls__pb2.CreatePollResponse.SerializeToString,
            ),
            'CastVote': grpc.unary_unary_rpc_method_handler(
                    servicer.CastVote,
                    request_deserializer=polls_dot_v1_dot_polls__pb2.CastVoteRequest.FromString,
                    response_serializer=polls_dot_v1_dot_polls__pb2.CastVoteResponse.SerializeToString,
            ),
            'GetResults': grpc.unary_unary_rpc_method_handler(
                    servicer.GetResults,
                    request_deserializer=polls_dot_v1_dot_polls__pb2.GetResultsRequest.FromString,
                    response_serializer=polls_dot_v1_dot_polls__pb2.GetResultsResponse.SerializeToString,
            ),
            'GetPoll': grpc.unary_unary_rpc_method_handler(
                    servicer.GetPoll,
                    request_deserializer=polls_dot_v1_dot_polls__pb2.GetPollRequest.FromString,
                    response_serializer=polls_dot_v1_dot_polls__pb2.GetPollResponse.SerializeToString,
            ),
            'ClosePoll': grpc.unary_unary_rpc_method_handler(
                    servicer.ClosePoll,
                    request_deserializer=polls_dot_v1_dot_polls__pb2.ClosePollRequest.FromString,
                    response_serializer=polls_dot_v1_dot_polls__pb2.ClosePollResponse.SerializeToString,
            ),
    }
    generic_handler = grpc.method_handlers_generic_handler(
            'polls.v1.PollService', rpc_method_handlers)
    server.add_generic_rpc_handlers((generic_handler,))
    server.add_registered_method_handlers('polls.v1.PollService', rpc_method_handlers)


class PollService(object):
    """Missing associated documentation comment in .proto file."""

    @staticmethod
    def CreatePoll(request,
            target,
            options=(),
            channel_credentials=None,
            call_credentials=None,
            insecure=False,
            compression=None,
            wait_for_ready=None,
            timeout=None,
            metadata=None):
        return grpc.experimental.unary_unary(
            request,
            target,
            '/polls.v1.PollService/CreatePoll',
            polls_dot_v1_dot_polls__pb2.CreatePollRequest.SerializeToString,
            polls_dot_v1_dot_polls__pb2.CreatePollResponse.FromString,
            options,
            channel_credentials,
            insecure,
            call_credentials,
            compression,
            wait_for_ready,
            timeout,
            metadata,
            _registered_method=True)

    @staticmethod
    def CastVote(request,
            target,
            options=(),
            channel_credentials=None,
            call_credentials=None,
            insecure=False,
            compression=None,
            wait_for_ready=None,
            timeout=None,
            metadata=None):
        return grpc.experimental.unary_unary(
            request,
            target,
            '/polls.v1.PollService/CastVote',
            polls_dot_v1_dot_polls__pb2.CastVoteRequest.SerializeToString,
            polls_dot_v1_dot_polls__pb2.CastVoteResponse.FromString,
            options,
            channel_credentials,
            insecure,
            call_credentials,
            compression,
            wait_for_ready,
            timeout,
            metadata,
            _registered_method=True)

    @staticmethod
    def GetResults(request,
            target,
            options=(),
            channel_credentials=None,
            call_credentials=None,
            insecure=False,
            compression=None,
            wait_for_ready=None,
            timeout=None,
            metadata=None):
        return grpc.experimental.unary_unary(
            request,
            target,
            '/polls.v1.PollService/GetResults',
            polls_dot_v1_dot_polls__pb2.GetResultsRequest.SerializeToString,
            polls_dot_v1_dot_polls__pb2.GetResultsResponse.FromString,
            options,
            channel_credentials,
            insecure,
            call_credentials,
            compression,
            wait_for_ready,
            timeout,
            metadata,
            _registered_method=True)

    @staticmethod
    def GetPoll(request,
            target,
            options=(),
            channel_credentials=None,
            call_credentials=None,
            insecure=False,
            compression=None,
            wait_for_ready=None,
            timeout=None,
            metadata=None):
        return grpc.experimental.unary_unary(
            request,
            target,
            '/polls.v1.PollService/GetPoll',
            polls_dot_v1_dot_polls__pb2.GetPollRequest.SerializeToString,
            polls_dot_v1_dot_polls__pb2.GetPollResponse.FromString,
            options,
            channel_credentials,
            insecure,
            call_credentials,
            compression,
            wait_for_ready,
            timeout,
            metadata,
            _registered_method=True)

    @staticmethod
    def ClosePoll(request,
            target,
            options=(),
            channel_credentials=None,
            call_credentials=None,
            insecure=False,
            compression=None,
            wait_for_ready=None,
            timeout=None,
            metadata=None):
        return grpc.experimental.unary_unary(
            request,
            target,
            '/polls.v1.PollService/ClosePoll',
            polls_dot_v1_dot_polls__pb2.ClosePollRequest.SerializeToString,
            polls_dot_v1_dot_polls__pb2.ClosePollResponse.FromString,
            options,
            channel_credentials,
            insecure,
            call_credentials,
            compression,
            wait_for_ready,
            timeout,
            metadata,
            _registered_method=True)
