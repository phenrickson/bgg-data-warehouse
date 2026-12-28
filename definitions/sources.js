// Every response from the BGG API, saved as the text of a Python dict
declare({
  schema: "raw",
  name: "raw_responses"
});

// Local raw source: BGG fetch metadata (used for per-game provenance in game_profile)
declare({
  schema: "raw",
  name: "fetched_responses"
});

// Cross-project source: ML predictions from bgg-predictive-models
declare({
  database: "bgg-predictive-models",
  schema: "raw",
  name: "ml_predictions_landing"
});

declare({
  database: "bgg-predictive-models",
  schema: "raw",
  name: "complexity_predictions"
});

declare({
  database: "bgg-predictive-models",
  schema: "raw",
  name: "game_embeddings"
});

declare({
  database: "bgg-predictive-models",
  schema: "raw",
  name: "description_embeddings"
});

declare({
  database: "bgg-predictive-models",
  schema: "raw",
  name: "game_coordinates"
});

declare({
  database: "bgg-predictive-models",
  schema: "raw",
  name: "collection_predictions_landing"
});

declare({
  database: "bgg-predictive-models",
  schema: "raw",
  name: "collection_models_registry"
});

declare({
  database: "bgg-predictive-models",
  schema: "collections",
  name: "user_collections"
});
