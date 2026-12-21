# Purpose: Build TCP, bounded framed transport, and strict binary protocol connections for each RPC.
# Notes: Frames are capped at 2 MiB, and clients are not shared across threads. Failure to open a
# connection confirms no generation request was sent; a later timeout does not establish that.

"""The Thrift stack: TCP socket -> bounded framed transport -> binary protocol."""

from llm_contract.generated import LlmService
from thrift.protocol import TBinaryProtocol
from thrift.transport import TSocket, TTransport

from app.errors import InferenceUnavailable
from app.inference.settings import InferenceSettings

MAX_FRAME_BYTES = 2 * 1024 * 1024


# Purpose: Wrap a socket in framed Thrift transport with the shared maximum frame size.
# References: app/inference/rpc/transport.py:Connection.__init__.
def framed(socket: TSocket.TSocket) -> TTransport.TFramedTransport:
    return TTransport.TFramedTransport(socket, max_frame_size=MAX_FRAME_BYTES)


# Purpose: Build strict binary Thrift serialization with bounded string and container lengths.
# References: app/inference/rpc/transport.py:Connection.__enter__.
def binary(transport: TTransport.TFramedTransport) -> TBinaryProtocol.TBinaryProtocol:
    return TBinaryProtocol.TBinaryProtocol(
        transport,
        strictRead=True,
        strictWrite=True,
        string_length_limit=MAX_FRAME_BYTES,
        container_length_limit=64,
    )


class Connection:
    """One connection per short RPC; generated clients are never shared across threads.

    A class context manager also works with Thrift's immutable generated exceptions.
    """

    # Purpose: Configure one TCP socket timeout and its bounded framed transport.
    # References: app/inference/rpc/client.py:ThriftReviewClient._call constructs Connection.
    def __init__(self, settings: InferenceSettings) -> None:
        socket = TSocket.TSocket(settings.thrift_host, settings.thrift_port)
        socket.setTimeout(round(settings.thrift_socket_timeout_seconds * 1000))
        self.transport = framed(socket)

    # Purpose: Open transport and return a generated client, distinguishing failures before any RPC.
    # References: Python invokes this context-manager hook for the with statement in
    # app/inference/rpc/client.py:ThriftReviewClient._call.
    def __enter__(self) -> LlmService.Client:
        try:
            self.transport.open()
        except Exception as exc:
            self.transport.close()
            if isinstance(exc, (OSError, TTransport.TTransportException)):
                # No generated RPC has run yet, so no request was sent on this connection.
                raise InferenceUnavailable() from None
            raise
        return LlmService.Client(binary(self.transport))

    # Purpose: Close the per-call transport when leaving the context, including exceptional exits.
    # References: Python invokes this context-manager hook for the with statement in
    # app/inference/rpc/client.py:ThriftReviewClient._call.
    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.transport.close()
