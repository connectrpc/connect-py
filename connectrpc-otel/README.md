# connectrpc-otel

OpenTelemetry instrumentation for Connect to generate server and client spans and metrics
for requests with support for auto-instrumentation.

## Example

```python
from connectrpc_otel import OpenTelemetryInterceptor

from eliza_connect import ElizaServiceWSGIApplication, ElizaServiceClientSync
from eliza_pb import SayRequest

from ._service import MyElizaService

app = ElizaServiceWSGIApplication(
    MyElizaService(), interceptors=[OpenTelemetryInterceptor()]
)


def make_request():
    client = ElizaServiceClientSync(
        "http://localhost:8080", interceptors=[OpenTelemetryInterceptor(client=True)]
    )
    resp = client.say(SayRequest(sentence="Hello!"))
    print(resp)
```

## Headers and trailers

Spans record no request or response metadata by default, since headers can carry
credentials. List the keys to record, and they appear as
`rpc.request.header.<key>`, `rpc.response.header.<key>`, and
`rpc.response.trailer.<key>` attributes:

```python
OpenTelemetryInterceptor(
    capture_request_headers=["x-request-id"],
    capture_response_headers=["x-cache"],
    capture_response_trailers=["x-cost"],
)
```

`ConnectInstrumentor().instrument()` accepts them as `rpc_capture_request_headers`,
`rpc_capture_response_headers`, and `rpc_capture_response_trailers`.
