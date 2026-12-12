"""deepagents on Temporal (DAT), phase 7 (PLAN.md, 2026-12-12).

DAT-step: every graph node is a Temporal activity (official temporalio-langgraph plugin); state lives in
          the workflow history, LangGraph keeps only an InMemorySaver.
DAT-run:  one activity runs a whole turn (agent.ainvoke) with the MariaDB checkpointer, as DA does;
          Temporal supervises, retries and schedules.
"""
