# Domain Docs

Before exploring, read root [`CONTEXT.md`](../../CONTEXT.md) and the relevant sections of [`docs/adr.md`](../adr.md).

## Layout

This is a single-context repository:

```text
/
├── CONTEXT.md
├── docs/adr.md
└── src/
```

Use the glossary vocabulary from `CONTEXT.md`. If work contradicts an ADR, surface the conflict explicitly instead of silently overriding it.

Add new decisions as sections in `docs/adr.md` with the next ADR number. Add the corresponding anchor and table of contents entry in the same change.
