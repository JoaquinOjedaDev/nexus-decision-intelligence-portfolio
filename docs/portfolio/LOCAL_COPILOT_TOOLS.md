# Evidence assistant

The default assistant returns excerpts and citations from project documentation. The optional local Ollama model can use one tool to read forecasts, inventory risk, recommendations, supplier terms, or scenario results. It can also display an unsubmitted mock order draft.

Start the frozen application with `nexus portfolio serve --local-model` after installing its configured model locally. The server verifies access to the current recommendation and supplies the recorded values. Approval and execution require an authorized operator.

The [fictional supplier documents](../../fixtures/local_copilot/portfolio-demo-v1/README.md) supply the contractual examples. The [24-case evaluation](../../fixtures/local_copilot/portfolio-holdout-v4.json) covers tool selection, citations, and refusals. The [installed-model test](../../tests/test_portfolio_local_copilot_holdout.py) is opt-in.
