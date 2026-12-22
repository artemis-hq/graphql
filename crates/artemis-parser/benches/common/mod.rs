//! Additional realistic parser workloads covering multi-line block strings,
//! description-heavy SDL, comment-heavy documents, and error-heavy inputs.

use std::fmt::Write as _;

/// Realistic documented SDL (~45 KB) with multi-line indented `"""..."""`
/// descriptions on types, fields, arguments, input fields, and enum values,
/// plus single-line formatted block descriptions and an escaped triple quote.
pub(crate) fn described_sdl() -> String {
    let mut out = String::with_capacity(48 * 1024);
    for i in 0..40 {
        let _ = write!(
            out,
            r#""""
Domain {i} entity representing a versioned catalog resource.

Supports pagination, audit metadata, and federation entity resolution.
Example usage with escaped quotes: \"""example\"""
"""
type CatalogResource{i} {{
  """
  Globally unique opaque identifier for this resource.
  """
  id: ID!

  """
  Human-readable title displayed in search results and detail pages.
  Must be non-empty UTF-8 text.
  """
  title: String!

  """
  Optional short summary.
  """
  summary: String

  """
  Fetch related items for this resource.

  Results are ordered by creation timestamp descending.
  """
  items(
    """
    Maximum number of items to return (default 20).
    """
    first: Int = 20
    """
    Opaque pagination cursor returned from a previous page.
    """
    after: String
  ): [String!]!

  """
  Lifecycle status of the resource.
  """
  status: CatalogStatus{i}!
}}

"""
Status values for CatalogResource{i}.
"""
enum CatalogStatus{i} {{
  """
  Not yet visible to external consumers.
  """
  DRAFT
  """
  Published and indexed for search.
  """
  PUBLISHED
  """
  Soft-deleted and excluded from default listings.
  """
  ARCHIVED
}}

"#,
        );
    }
    out
}

/// Comment-heavy SDL (~45 KB) with section headers, multi-line `#` comment
/// blocks, and inline comments on fields and enum values.
pub(crate) fn comment_heavy_sdl() -> String {
    let mut out = String::with_capacity(48 * 1024);
    out.push_str(
        "# =============================================================================\n\
         # GraphQL Schema Definition — Auto-generated from domain specifications\n\
         # Do not edit manually; regenerate via the schema build pipeline.\n\
         # =============================================================================\n\n",
    );
    for i in 0..60 {
        let _ = write!(
            out,
            "# -----------------------------------------------------------------------------\n\
             # Domain {i}: primary record, filter input, and status enumeration\n\
             # Owner: platform-team-{i} | SLA: 99.95% | Region: multi-region\n\
             # -----------------------------------------------------------------------------\n\
             # Main entity type for domain {i}\n\
             type Record{i} {{\n\
               id: ID! # globally unique identifier\n\
               slug: String! # URL-safe unique key\n\
               title: String! # display label shown in UI\n\
               # Optional fields populated asynchronously by background workers\n\
               summary: String # may be null for legacy records\n\
               score: Float! # normalized relevance score in [0.0, 1.0]\n\
               tags: [String!]! # deduplicated lowercase labels\n\
               createdAt: String! # ISO-8601 UTC timestamp\n\
               updatedAt: String! # ISO-8601 UTC timestamp\n\
             }}\n\
             \n\
             # Lifecycle states for Record{i}\n\
             enum Record{i}Status {{\n\
               DRAFT # initial editable state\n\
               ACTIVE # live and searchable\n\
               ARCHIVED # retained for audit only\n\
             }}\n\n",
        );
    }
    out
}

/// Error-heavy document (~16 KB) with ~160 syntax and lexical errors across
/// many lines so both incremental `SourceLocation` computation (first 100
/// errors) and saturated error dropping (remaining errors) are exercised.
pub(crate) fn error_heavy_document() -> String {
    let mut out = String::with_capacity(20 * 1024);
    for i in 0..40 {
        let _ = write!(
            out,
            "type BrokenType{i} {{\n\
               id: ID!\n\
               badType: !String\n\
               missingColon String!\n\
               goodField(limit: Int = 10): [String!]!\n\
             }}\n\
             query BrokenQuery{i}($id: ID! = $badVar) {{\n\
               user(id: $id) {{\n\
                 id\n\
                 brokenArg(a: )\n\
                 name\n\
               }}\n\
             }}\n\
             enum BadEnum{i} {{\n\
               ALPHA\n\
               true\n\
               BETA\n\
             }}\n\n",
        );
    }
    out
}
