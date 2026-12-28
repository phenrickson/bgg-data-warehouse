"""Reader for the ``games`` resource of the warehouse read API.

Pure query functions over BigQuery — one per block plus a ``get_game`` aggregator.
Every function accepts an optional ``client`` for dependency injection (tests pass a
fake), and parameterizes ``game_id`` via ``ScalarQueryParameter`` (never string
interpolation). Tables are resolved through ``src.warehouse.bq.dataset`` so no
project/dataset is hard-coded.
"""

from concurrent.futures import ThreadPoolExecutor
from typing import Any, Optional

from google.cloud import bigquery

from src.warehouse.bq import dataset, get_client

# Columns are listed explicitly rather than `SELECT *`. These serving tables are not
# clustered on game_id, so a query scans every row of every column it names — and a
# star-select would silently grow more expensive each time a column is added upstream.
# The lists below reproduce the tables' current shape exactly (no contract change);
# `description` stays included, since dropping it is a ~37% saving that clustering
# would make you want to reverse.
FEATURE_COLUMNS = [
    "game_id", "name", "year_published",
    "bayes_average", "average_rating", "average_weight", "users_rated",
    "hurdle", "geek_rating", "complexity", "rating", "log_users_rated", "num_weights",
    "min_players", "max_players", "min_playtime", "max_playtime", "min_age",
    "image", "thumbnail", "description",
    "categories", "mechanics", "publishers", "designers", "artists", "families",
    "load_timestamp", "last_updated",
]

PLAYER_COUNT_COLUMNS = [
    "game_id", "name", "player_count",
    "best_votes", "recommended_votes", "not_recommended_votes", "total_votes",
    "best_percentage", "recommended_percentage",
]

EMBEDDING_COLUMNS = [
    "game_id", "umap_1", "umap_2", "pca_1", "pca_2",
    "embedding_model", "embedding_version", "created_ts",
]

PROVENANCE_COLUMNS = ["record_id", "game_id", "fetch_timestamp", "fetch_status"]


def _rows(client: bigquery.Client, sql: str, game_id: int, extra_params=None) -> list[dict]:
    params = [bigquery.ScalarQueryParameter("game_id", "INT64", game_id)]
    if extra_params:
        params.extend(extra_params)
    job_config = bigquery.QueryJobConfig(query_parameters=params)
    return [dict(row) for row in client.query(sql, job_config=job_config).result()]


def get_feature_row(game_id: int, client: Optional[bigquery.Client] = None) -> Optional[dict[str, Any]]:
    """The game's row from ``games_features`` (no player counts). ``None`` if unknown."""
    client = client or get_client()
    rows = _rows(
        client,
        f"SELECT {', '.join(FEATURE_COLUMNS)} FROM `{dataset('analytics')}.games_features` "
        "WHERE game_id = @game_id LIMIT 1",
        game_id,
    )
    return rows[0] if rows else None


def get_player_counts(game_id: int, client: Optional[bigquery.Client] = None) -> list[dict[str, Any]]:
    """Per-player-count recommendation rows.

    Split out from :func:`get_features` so ``/players`` can be served without scanning
    ``games_features`` at all.
    """
    client = client or get_client()
    return _rows(
        client,
        f"SELECT {', '.join(PLAYER_COUNT_COLUMNS)} "
        f"FROM `{dataset('analytics')}.player_count_recommendations` "
        "WHERE game_id = @game_id ORDER BY player_count",
        game_id,
    )


def get_features(game_id: int, client: Optional[bigquery.Client] = None) -> Optional[dict[str, Any]]:
    """Game record + per-player-count recommendations. ``None`` if the game is unknown."""
    client = client or get_client()
    features = get_feature_row(game_id, client=client)
    if features is None:
        return None
    features["player_counts"] = get_player_counts(game_id, client=client)
    return features


def get_predictions(game_id: int, client: Optional[bigquery.Client] = None) -> Optional[dict[str, Any]]:
    """Latest prediction row plus ``first_prediction_ts``.

    ``bgg_predictions`` holds one (latest) row per game and is year-filtered, so older
    games legitimately have no row. Full time-series history would read
    ``ml_predictions_landing`` and is deferred to a later slice.

    ``bgg_predictions`` already joins ``game_first_prediction`` itself, so it carries
    ``first_prediction_ts`` (and ``is_new_1d``/``is_new_7d``) — joining it again here
    both duplicated the field and referenced a second table for nothing (BigQuery bills
    a 10 MB minimum *per table*).

    This is the one query that keeps ``SELECT *``: the column set is owned by the ML
    pipeline and grows when new model outputs are added, so enumerating it would
    silently drop new predictions. At ~6 MB there is nothing to gain by pinning it.
    """
    client = client or get_client()
    rows = _rows(
        client,
        f"SELECT * FROM `{dataset('predictions')}.bgg_predictions` WHERE game_id = @game_id",
        game_id,
    )
    return rows[0] if rows else None


def get_embedding(game_id: int, client: Optional[bigquery.Client] = None) -> Optional[dict[str, Any]]:
    """UMAP/PCA coordinates for the game. ``None`` if not embedded."""
    client = client or get_client()
    rows = _rows(
        client,
        f"SELECT {', '.join(EMBEDDING_COLUMNS)} "
        f"FROM `{dataset('predictions')}.bgg_game_coordinates` "
        "WHERE game_id = @game_id",
        game_id,
    )
    return rows[0] if rows else None


# ML.DISTANCE needs literals for the metric, and the embedding column name is chosen by
# `dims` — neither can be a query parameter, so both are allow-listed before being
# interpolated. Never interpolate these values unvalidated.
DISTANCE_METRICS = {"COSINE", "EUCLIDEAN", "DOT_PRODUCT"}
EMBEDDING_DIMS = {8: "embedding_8", 16: "embedding_16", 32: "embedding_32", 64: "embedding"}

# Precomputed neighbour profiles, mirrored from includes/similarity_profiles.js in
# bgg-data-warehouse. A caller may only ask for one of these by name; anything else is
# a client error (400), not an empty list. `similar` is the default — it covers every
# game and is what the game-detail card serves. The tuple order is the order the game
# document's `similar_profiles` map is built in, so it stays stable for callers/tests.
PROFILE_NAMES = ("similar", "recommender", "sicko")
KNOWN_PROFILES = frozenset(PROFILE_NAMES)
DEFAULT_PROFILE = "similar"

# The `similar` profile's live-query semantics, mirrored from
# definitions/game_neighbors.sqlx. Used only to fill gaps when a caller tunes *some*
# parameters (band ±0.75, min 100 ratings match the deployed `similar` profile).
DEFAULT_MIN_RATINGS = 100
DEFAULT_COMPLEXITY_BAND = 0.75
DEFAULT_TOP_K = 10


def _check_profile(profile: str) -> None:
    if profile not in KNOWN_PROFILES:
        raise ValueError(
            f"unknown profile: {profile!r} (known: {', '.join(sorted(KNOWN_PROFILES))})"
        )


def get_similar(
    game_id: int,
    *,
    profile: str = DEFAULT_PROFILE,
    n: Optional[int] = None,
    band: Optional[float] = None,
    metric: Optional[str] = None,
    min_ratings: Optional[int] = None,
    dims: Optional[int] = None,
    client: Optional[bigquery.Client] = None,
) -> list[dict[str, Any]]:
    """Nearest neighbours, filtered the way the front-end filters them.

    With no tuning parameters this reads the **precomputed** ``game_neighbors`` table
    for the named ``profile`` (one partitioned lookup). Supplying any of ``n``/``band``/
    ``metric``/``min_ratings``/``dims`` falls through to the **live** query over
    ``game_similarity_search`` — which ignores ``profile`` and ranks with the tuning
    parameters directly. An unknown ``profile`` raises ``ValueError`` on the precomputed
    path (the live path never consults it).
    """
    client = client or get_client()
    if all(v is None for v in (n, band, metric, min_ratings, dims)):
        return _similar_precomputed(game_id, profile, client)
    return _similar_live(
        game_id,
        n=n or DEFAULT_TOP_K,
        band=DEFAULT_COMPLEXITY_BAND if band is None else band,
        metric=(metric or "COSINE").upper(),
        min_ratings=DEFAULT_MIN_RATINGS if min_ratings is None else min_ratings,
        dims=dims or 64,
        client=client,
    )


def _similar_precomputed(game_id: int, profile: str, client: bigquery.Client) -> list[dict[str, Any]]:
    _check_profile(profile)
    rows = _rows(
        client,
        f"SELECT similar FROM `{dataset('analytics')}.game_neighbors` "
        "WHERE profile = @profile AND game_id = @game_id",
        game_id,
        extra_params=[bigquery.ScalarQueryParameter("profile", "STRING", profile)],
    )
    return [dict(s) for s in rows[0]["similar"]] if rows else []


def _similar_all_profiles(
    game_id: int, client: bigquery.Client
) -> dict[str, list[dict[str, Any]]]:
    """Every profile's precomputed neighbour list for one game, keyed by profile name.

    One lookup on ``game_neighbors`` (clustered ``profile, game_id``) with no ``profile``
    filter — at most three rows. A profile with no row for this game (``sicko`` below its
    30-rating floor, ``recommender`` for the rare unrated game) maps to ``[]``, so the
    key set is always the full :data:`PROFILE_NAMES` and the caller never ``KeyError``s.

    The game document uses this instead of a single-profile lookup so the front-end can
    switch neighbour lists client-side without a refetch.
    """
    rows = _rows(
        client,
        f"SELECT profile, similar FROM `{dataset('analytics')}.game_neighbors` "
        "WHERE game_id = @game_id",
        game_id,
    )
    by_profile = {r["profile"]: [dict(s) for s in r["similar"]] for r in rows}
    return {name: by_profile.get(name, []) for name in PROFILE_NAMES}


def _similar_live(
    game_id: int, *, n: int, band: float, metric: str, min_ratings: int,
    dims: int, client: bigquery.Client,
) -> list[dict[str, Any]]:
    if metric not in DISTANCE_METRICS:
        raise ValueError(f"unsupported distance metric: {metric!r}")
    if dims not in EMBEDDING_DIMS:
        raise ValueError(f"unsupported embedding dims: {dims!r}")
    column = EMBEDDING_DIMS[dims]

    # Filter first, then rank — the candidate set is source-relative, which is exactly
    # why an unfiltered global ranking gives different (and worse) results.
    sql = f"""
    WITH src AS (
      SELECT complexity, {column} AS embedding
      FROM `{dataset('analytics')}.game_similarity_search`
      WHERE game_id = @game_id
    )
    SELECT
      s.game_id,
      s.name,
      s.year_published,
      ML.DISTANCE(s.{column}, src.embedding, '{metric}') AS distance
    FROM `{dataset('analytics')}.game_similarity_search` s, src
    WHERE s.game_id != @game_id
      AND s.users_rated >= @min_ratings
      AND s.complexity BETWEEN src.complexity - @band AND src.complexity + @band
    ORDER BY distance ASC
    LIMIT @n
    """
    return _rows(
        client, sql, game_id,
        extra_params=[
            bigquery.ScalarQueryParameter("n", "INT64", n),
            bigquery.ScalarQueryParameter("band", "FLOAT64", band),
            bigquery.ScalarQueryParameter("min_ratings", "INT64", min_ratings),
        ],
    )


# An explicit pool travels as an array parameter; cap it so a request can't ship an
# unbounded list into the query. Sized past the viewer's whole catalog (~35k games): its
# "Help me find a game" posts every game matching the reader's answers, and one broad
# answer can match ~12,000.
MAX_POOL_IDS = 50_000


def get_similar_pooled(
    game_id: int,
    *,
    collection: Optional[str] = None,
    exclude_collection: Optional[str] = None,
    year_min: Optional[int] = None,
    ids: Optional[list[int]] = None,
    client: Optional[bigquery.Client] = None,
) -> dict[str, list[dict[str, Any]]]:
    """Every profile's neighbours for one game, **within a pool**, computed live.

    The same logic as ``definitions/game_neighbors.sqlx`` — rating blend, complexity band,
    similarity floor, rating-percentile floor/ceiling, source ratings floor, product-line
    cap, ``top_k`` — for a single source, with the candidates restricted to the pool. The
    parameters come from ``analytics.similarity_profiles`` (materialized from the same
    ``includes/similarity_profiles.js``), so this path and the precomputed table cannot
    drift. Unrestricted, it reproduces ``game_neighbors`` exactly (checked 2026-09-24).

    Pool forms combine with AND: ``collection`` (a username's owned games),
    ``exclude_collection`` (everything *except* a username's owned games — "what's out
    there like this that I don't have"), ``year_min``, ``ids``. At least one is required — without a pool the precomputed table already
    answers, via :func:`get_similar` / :func:`get_game`.

    Returns ``{profile: [rows]}`` keyed by every profile name, ``[]`` where a profile has no
    neighbours in the pool — the game document's ``similar_profiles`` shape.

    Cost is a full scan of ``game_similarity_search`` (~75 MB, ~3 s) whatever the pool: the
    global rating percentile and the seed lookup read the whole table.
    """
    if collection is None and exclude_collection is None and year_min is None and not ids:
        raise ValueError("a pool is required: collection, exclude_collection, year_min or ids")
    if ids and len(ids) > MAX_POOL_IDS:
        raise ValueError(f"too many ids in pool: {len(ids)} (max {MAX_POOL_IDS})")

    predicates, params = [], []
    if collection is not None:
        predicates.append(
            f"g.game_id IN (SELECT game_id FROM `{dataset('collections')}.user_collections` "
            "WHERE username = @username AND owned = TRUE)"
        )
        params.append(bigquery.ScalarQueryParameter("username", "STRING", collection))
    if exclude_collection is not None:
        predicates.append(
            f"g.game_id NOT IN (SELECT game_id FROM `{dataset('collections')}.user_collections` "
            "WHERE username = @exclude_username AND owned = TRUE)"
        )
        params.append(
            bigquery.ScalarQueryParameter("exclude_username", "STRING", exclude_collection))
    if year_min is not None:
        predicates.append("g.year_published >= @year_min")
        params.append(bigquery.ScalarQueryParameter("year_min", "INT64", year_min))
    if ids:
        predicates.append("g.game_id IN UNNEST(@ids)")
        params.append(bigquery.ArrayQueryParameter("ids", "INT64", list(ids)))

    gss = f"`{dataset('analytics')}.game_similarity_search`"
    sql = f"""
    WITH profiles AS (
      SELECT * FROM `{dataset('analytics')}.similarity_profiles`
    ),
    rating_pct AS (
      SELECT game_id, PERCENT_RANK() OVER (ORDER BY geek_rating) AS geek_pct
      FROM {gss} WHERE geek_rating > 0
    ),
    src AS (
      SELECT complexity, users_rated, embedding
      FROM {gss} WHERE game_id = @game_id AND complexity IS NOT NULL
    ),
    cand AS (
      SELECT g.game_id, g.name, g.year_published, g.complexity, g.users_rated,
             g.average_rating, g.geek_rating, g.embedding
      FROM {gss} g
      WHERE g.complexity IS NOT NULL AND g.game_id != @game_id
        AND {' AND '.join(predicates)}
    ),
    pairs AS (
      SELECT t.* EXCEPT (embedding), s.complexity AS src_complexity, s.users_rated AS src_users,
             ML.DISTANCE(t.embedding, s.embedding, 'COSINE') AS distance
      FROM cand t CROSS JOIN src s
    ),
    scored AS (
      SELECT
        p.name AS profile, p.max_per_family AS cap, p.top_k,
        pr.game_id, pr.name, pr.year_published, pr.distance, pr.average_rating, pr.geek_rating,
        pl.product_line_id AS line,
        p.weight * (1 - pr.distance) + (1 - p.weight) * COALESCE(rp.geek_pct, 0) AS score
      FROM pairs pr
      CROSS JOIN profiles p
      LEFT JOIN rating_pct rp ON rp.game_id = pr.game_id
      LEFT JOIN `{dataset('analytics')}.game_product_line` pl ON pl.game_id = pr.game_id
      WHERE pr.src_users >= p.source_min_users_rated
        AND pr.users_rated >= p.min_users_rated
        AND (p.complexity_band IS NULL
             OR pr.complexity BETWEEN pr.src_complexity - p.complexity_band
                                  AND pr.src_complexity + p.complexity_band)
        AND (1 - pr.distance) >= p.min_similarity
        AND (p.min_rating_pct = 0 OR COALESCE(rp.geek_pct, 0) >= p.min_rating_pct)
        AND (p.max_rating_pct = 1 OR COALESCE(rp.geek_pct, 0) < p.max_rating_pct)
    ),
    kept AS (
      SELECT * FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY profile, line ORDER BY score DESC) AS line_rn
        FROM scored
      )
      -- a lineless game is never capped; cap 0 keeps only lineless games
      WHERE cap IS NULL OR line IS NULL OR line_rn <= cap
    ),
    ranked AS (
      SELECT *, ROW_NUMBER() OVER (PARTITION BY profile ORDER BY score DESC) AS rn FROM kept
    )
    SELECT profile,
           ARRAY_AGG(STRUCT(game_id, name, year_published, distance, average_rating, geek_rating)
                     ORDER BY score DESC) AS similar
    FROM ranked WHERE rn <= top_k
    GROUP BY profile
    """
    client = client or get_client()
    rows = _rows(client, sql, game_id, extra_params=params)
    by_profile = {r["profile"]: [dict(s) for s in r["similar"]] for r in rows}
    return {name: by_profile.get(name, []) for name in PROFILE_NAMES}


def get_provenance(game_id: int, client: Optional[bigquery.Client] = None) -> Optional[dict[str, Any]]:
    """Fetch/load metadata — when the warehouse last pulled this game from BGG."""
    client = client or get_client()
    rows = _rows(
        client,
        f"SELECT {', '.join(PROVENANCE_COLUMNS)} "
        f"FROM `{dataset('raw')}.fetched_responses` "
        "WHERE game_id = @game_id LIMIT 1",
        game_id,
    )
    return rows[0] if rows else None


def _profile_row(game_id: int, client: bigquery.Client) -> Optional[dict[str, Any]]:
    # SELECT * is deliberate here: game_profile is RANGE-partitioned on game_id, so this
    # reads a single partition (~2MB) and we want the whole row. The no-star rule applies
    # to the per-block readers, which scan unclustered tables.
    rows = _rows(
        client,
        f"SELECT * FROM `{dataset('analytics')}.game_profile` WHERE game_id = @game_id",
        game_id,
    )
    return rows[0] if rows else None


def get_game(
    game_id: int,
    client: Optional[bigquery.Client] = None,
    profile: str = DEFAULT_PROFILE,
) -> Optional[dict[str, Any]]:
    """Compose the full game document. ``None`` when the game has no profile row.

    Reads the pre-joined ``game_profile`` row plus every precomputed neighbour list for
    the game — two partitioned lookups rather than the old six-table fan-out. The two run
    concurrently so latency stays at roughly one query.

    The document carries all three neighbour lists under ``similar_profiles`` so the
    front-end can switch between them client-side without a refetch. ``profile`` still
    selects which list the top-level ``similar`` block mirrors (kept for back-compat);
    an unknown name raises ``ValueError`` (checked up front so it's a 400, not a 404 on
    a game that does exist).
    """
    _check_profile(profile)
    client = client or get_client()
    with ThreadPoolExecutor(max_workers=2) as pool:
        profile_f = pool.submit(_profile_row, game_id, client)
        similar_f = pool.submit(_similar_all_profiles, game_id, client)
        row = profile_f.result()
        similar_profiles = similar_f.result()

    if row is None:
        return None

    document = shape_document(row)
    return {
        "game_id": game_id,
        "features": document["features"],
        "predictions": document["predictions"],
        "embedding": document["embedding"],
        "similar": similar_profiles[profile],
        "similar_profiles": similar_profiles,
        "provenance": document["provenance"],
    }


def shape_document(row: dict[str, Any]) -> dict[str, Any]:
    """The game document from one ``game_profile`` row, without the similar lists.

    Shared by ``get_game`` and the Firestore sync, so the two cannot drift.
    """
    features = dict(row)
    # Nested blocks live alongside the feature columns in the table; lift them out so
    # the response shape matches what the API has always returned.
    predictions = features.pop("predictions", None)
    embedding = features.pop("embedding", None)
    provenance = features.pop("provenance", None)
    features["player_counts"] = [dict(pc) for pc in (features.pop("player_counts", None) or [])]

    return {
        "game_id": features["game_id"],
        "features": features,
        "predictions": dict(predictions) if predictions is not None else None,
        "embedding": dict(embedding) if embedding is not None else None,
        "provenance": dict(provenance) if provenance is not None else None,
    }
