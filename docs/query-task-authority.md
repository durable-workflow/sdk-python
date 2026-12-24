# Query loading and execution deadlines

Query loading and replay consume the original query budget. They do not give a
worker extra time to invoke a handler. When the query lease expires, the worker
stops loading and suppresses the handler. Server still decides whether a result
can be accepted.

The SDK asks the Server whether the claim still holds while it loads history,
and again after replay, just before it calls the handler. If the answer is no,
missing or malformed, the handler isn't called.

An already-running synchronous Python handler cannot be safely interrupted.
Keep query handlers short and free of side effects. Expiry can cancel async
execution and payload I/O, but an observation never reserves future commit
authority. A result refused by Server does not restart the query or its budget.
