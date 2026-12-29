## Settings (never commit real credentials)

| Copy this | To this | For |
|---|---|---|
| `app.env.example` | `app.env` | Airport, polling, optional live feed login |
| `snowflake.env.example` | `snowflake.env` | Snowflake login |

The real files are ignored by git. Environment variables with the same names win over the files.

`producer/opensky_inspect.py` is a separate helper that saves one raw sample. It reads
`OPENSKY_USERNAME` / `OPENSKY_PASSWORD`, or `config/opensky_oauth.json`.
