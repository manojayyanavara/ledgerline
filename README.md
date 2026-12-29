# ledgerline

A self-hosted invoice pipeline on Sarvam Document AI. It splits PDFs into jobs, never
pays for the same page twice, checks the extracted figures and queues doubtful
invoices for a person to review.

## Sarvam products used

[Sarvam Document AI](https://docs.sarvam.ai), called over its REST API:

- **Extract:** reads each invoice into structured fields, with a confidence score for each.
  Basic mode is the default; advanced can be chosen at upload.
- **Parse:** turns pages into text blocks, for uploads that ask for `parse`.

Tried so far on a sample invoice in Hindi and English. The language is set to Hindi
(`hi-IN`) by default.

## Run it

You need Docker.

```bash
cp .env.example .env   # then fill it in
docker compose --profile app up --build
```

This starts the API on http://127.0.0.1:8000 (try it from `/docs`) and a worker.
**The worker spends Sarvam credits.** It stops at `BUDGET_CAP_CREDITS`, 100 by default,
counted over everything ever spent. One credit is ₹1, before GST.

The API has no login. Keep it on your own machine.

## Use it

```bash
curl -F file=@invoice.pdf http://127.0.0.1:8000/documents   # upload
curl http://127.0.0.1:8000/documents/<id>                   # status and results
curl http://127.0.0.1:8000/reviews                          # waiting for review
curl -o invoice.pdf http://127.0.0.1:8000/documents/<id>/file
```

A finished document is `ACCEPTED` or `NEEDS_REVIEW`. To approve one, with any corrections:

```bash
curl http://127.0.0.1:8000/documents/<id>/approve -H 'Content-Type: application/json' \
  -d '{"reviewer": "asha", "corrections": {"grand_total": 67095}}'
```

Or reject it:

```bash
curl http://127.0.0.1:8000/documents/<id>/reject -H 'Content-Type: application/json' \
  -d '{"reviewer": "asha", "reason": "not an invoice"}'
```

## Develop

You also need [uv](https://docs.astral.sh/uv/). Run only the database and storage in
Docker, and the code on your machine:

```bash
docker compose up -d
uv run ledgerline migrate
uv run ledgerline api       # in one terminal
uv run ledgerline worker    # in another
```

```bash
uv run pytest        # needs Docker; uses a fake Sarvam, so it costs nothing
uv run ruff check .
```
