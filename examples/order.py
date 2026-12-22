"""An order: charge it, wait, ship it.

With a Server on port 8080, start the worker, and place an order in a second
terminal:

    python examples/order.py
    python examples/order.py 1001

Stop the worker during the wait and start it again: it ships the order, and it
doesn't charge a second time.
"""
import asyncio
import sys

from durable_workflow import Client, Worker, activity, workflow


# homepage:start
@workflow.defn(name="order")
class Order:
    def run(self, ctx, order):
        # The Server records each finished step.
        # After a crash, the workflow goes on
        # from there.
        yield ctx.schedule_activity("charge", [order])

        # 30 seconds or three days:
        # no process has to stay up.
        yield ctx.sleep(30)

        tracking = yield ctx.schedule_activity("ship", [order])
        return tracking
# homepage:end


@activity.defn(name="charge")
def charge(order: str) -> None:
    print(f"Charging for order {order}")


@activity.defn(name="ship")
def ship(order: str) -> str:
    print(f"Shipping order {order}")
    return f"TRACK-{order}"


async def main() -> None:
    async with Client("http://localhost:8080", token="dev-token") as client:
        if len(sys.argv) > 1:
            order = sys.argv[1]
            await client.start_workflow(
                workflow_type="order", workflow_id=f"order-{order}", task_queue="orders", input=[order],
            )
        else:
            await Worker(client, task_queue="orders", workflows=[Order], activities=[charge, ship]).run()


if __name__ == "__main__":
    asyncio.run(main())
