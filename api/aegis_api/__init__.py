"""AegisScale REST API, in layers.

    schemas       HTTP contract (pydantic models, enums for query params)
    routers/      thin HTTP handlers: validate, call the repository, return models
    controls      operator-controls merge logic (pure)
    repository    Repository Protocol + InfluxRepository (Flux builders are pure)
    security      API-key dependency, key injected rather than global
    dependencies  request-scoped dependencies (repository, clock)
    app           create_app(settings, repository=...): the application factory

``main.py`` next to this package is the composition root uvicorn loads.
"""
