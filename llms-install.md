# Installing Pipelinica MCP: notes for AI agents

These notes are for AI agents such as Cline that set up MCP servers for a person.

## Use the hosted server (recommended)

Pipelinica hosts this server at `https://app.pipelinica.com/mcp`. Nothing needs to be cloned, built or installed, and the person needs no API keys or platform apps of their own.

1. Add the server to the MCP settings. In Cline, that is `cline_mcp_settings.json`:

   ```json
   {
     "mcpServers": {
       "pipelinica": {
         "type": "streamableHttp",
         "url": "https://app.pipelinica.com/mcp",
         "disabled": false
       }
     }
   }
   ```

2. Connect to the server. It uses OAuth 2.1 with dynamic client registration, so the client opens a browser window for the sign-in.
3. Ask the person to sign in to Pipelinica in that window. A new account is free and needs no card. On the same screen they choose which platforms and ad accounts the AI may read (Reporting) or change (Editing).
4. If the person has not connected an ad account yet, they can connect one at `https://app.pipelinica.com` in a few clicks.
5. Call the `list_platforms` tool to check the setup. It lists the platforms and connections the AI can use.

Every change the AI proposes is shown as a preview first (`preview_change`), and it is made only after the person approves it (`apply_change`).

## Run it from source (only if the person asks for it)

Self-hosting needs the person's own app on every platform (for example a Google Cloud OAuth client with Google Ads API access, or a Meta app) and their own logins. Follow "Run it on your own computer" in `README.md`: Python 3.13, `uv sync`, a `pipelinica-mcp.yaml` copied from `pipelinica-mcp.example.yaml`, then a stdio server:

```json
{
  "mcpServers": {
    "pipelinica": {
      "command": "uv",
      "args": ["--directory", "/path/to/pipelinica-mcp", "run", "pipelinica-mcp", "--config", "/path/to/pipelinica-mcp.yaml"]
    }
  }
}
```

Keep `pipelinica-mcp.yaml` private: it holds the person's logins.
