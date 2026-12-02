"""The Pipelinica MCP (docs/mcp.md): generic tools over the connector contract (reads, and the
changes of connectors with `actions`), so every source gets them with no MCP code. Imports only
`pipelinica.connectors` and the MCP SDK; the web app supplies the account (`tools.Workspace`) and
the token check."""
