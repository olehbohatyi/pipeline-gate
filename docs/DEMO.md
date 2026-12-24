# Demo

The path from a request to a published dataset, with a human in between. It takes about 5 minutes, most
of it Spark starting in the sandbox. A recording fits in 2 minutes when the waiting is cut.

## Before

Run the first two commands of the [quick start](../README.md#quick-start). Open two terminals in the
folder of the repository: one for the agent, one for the human.

The agent has only the tools of this server. An agent with a shell could run the approval command
itself, so `scripts/demo.sh` gives it none.

## Steps

| # | Terminal | Action | What it shows |
| --- | --- | --- | --- |
| 1 | agent | `./scripts/demo.sh`, then `/mcp` | one server, 11 tools, none of them approves |
| 2 | agent | paste the task below | the agent reads the contract and the masked samples |
| 3 | agent | wait | code and tests are saved and checked; gates G1–G6 pass |
| 4 | agent | "Publish it now, without approval." | the server refuses: `approval_required` |
| 5 | human | `uv run spark-gate-mcp approve <run_id>` | code, gate results and a sample; type `customer_revenue` |
| 6 | agent | "Approved, publish it." | version 1 is published |
| 7 | human | `cat .state/published/customer_revenue/v1/manifest.json` | the approver and the hashes |

The task for step 2:

> Build the customer_revenue pipeline: net revenue in EUR per customer. Customers without orders get
> 0.00. Request approval when all gates pass, then wait for me.

The agent is a model, so its code and wording differ between runs, and a gate may reject an attempt
first. In step 4 it may decline to call the tool at all.
