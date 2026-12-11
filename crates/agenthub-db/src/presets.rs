use crate::{DbError, Tx, begin};
use agenthub_core::models::AgentPreset;
use sqlx::{PgPool, types::Json};

pub async fn publish(pool: &PgPool, p: &AgentPreset) -> Result<i32, DbError> {
    let mut tx = begin(pool).await?;
    sqlx::query("SELECT pg_advisory_xact_lock(1,hashtext($1))")
        .bind(&p.slug)
        .execute(&mut *tx)
        .await?;
    let version: Option<i32> = sqlx::query_scalar(
        "UPDATE agent_presets SET is_latest=false WHERE slug=$1 AND is_latest
        RETURNING version",
    )
    .bind(&p.slug)
    .fetch_optional(&mut *tx)
    .await?;
    let version = version
        .unwrap_or(0)
        .checked_add(1)
        .ok_or(DbError::Invalid("preset version overflow"))?;
    insert(&mut tx, p, version).await?;
    tx.commit().await?;
    Ok(version)
}

pub async fn seed(pool: &PgPool, p: &AgentPreset) -> Result<(), DbError> {
    let mut tx = begin(pool).await?;
    sqlx::query("SELECT pg_advisory_xact_lock(1,hashtext($1))")
        .bind(&p.slug)
        .execute(&mut *tx)
        .await?;
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT FROM agent_presets WHERE slug=$1 AND version=$2)")
            .bind(&p.slug)
            .bind(p.version)
            .fetch_one(&mut *tx)
            .await?;
    if !exists {
        sqlx::query(
            "UPDATE agent_presets SET is_latest=false WHERE slug=$1 AND is_latest AND version<$2",
        )
        .bind(&p.slug)
        .bind(p.version)
        .execute(&mut *tx)
        .await?;
        insert(&mut tx, p, p.version).await?;
    }
    tx.commit().await?;
    Ok(())
}

async fn insert(tx: &mut Tx<'_>, p: &AgentPreset, version: i32) -> Result<(), DbError> {
    let sql = "INSERT INTO agent_presets(slug,version,is_latest,title,system_prompt,preferred_models,reasoning_effort,
        max_reasoning_effort,sandbox_policy,allowed_tools,skills_enabled,mcp_servers,default_json_schema,default_json_schema_path,
        enable_smeta_validator,max_repair_turns,methodology_config,
        capability_packs,validators,validator_config,repair_prompt_template)
        SELECT slug,$2,NOT EXISTS (SELECT FROM agent_presets AS existing WHERE existing.slug=p.slug AND existing.is_latest),
        title,system_prompt,preferred_models,reasoning_effort,max_reasoning_effort,sandbox_policy,
        allowed_tools,skills_enabled,mcp_servers,default_json_schema,default_json_schema_path,enable_smeta_validator,max_repair_turns,
        COALESCE(methodology_config,'{}'::jsonb),
        COALESCE(capability_packs,'[]'::jsonb),COALESCE(validators,'[]'::jsonb),validator_config,repair_prompt_template
        FROM jsonb_populate_record(NULL::agent_presets,$1) p";
    sqlx::query(sql)
        .bind(Json(p))
        .bind(version)
        .execute(&mut **tx)
        .await?;
    Ok(())
}
pub async fn get(
    pool: &PgPool,
    slug: &str,
    version: Option<i32>,
) -> Result<Option<AgentPreset>, DbError> {
    let sql = "SELECT to_jsonb(p) || jsonb_build_object(
        'methodology_config',NULLIF(methodology_config,'{}'::jsonb)) FROM agent_presets p WHERE slug=$1 AND
        (version=$2 OR ($2 IS NULL AND is_latest))";
    let row: Option<Json<AgentPreset>> = sqlx::query_scalar(sql)
        .bind(slug)
        .bind(version)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(|p| p.0))
}
