package com.iomete.catalogsync.config

import com.iomete.catalogsync.CoreClient.CatalogDetails
import com.iomete.catalogsync.metadata.MetadataScraper
import com.iomete.catalogsync.sparkCatalogKey
import org.slf4j.Logger
import org.slf4j.LoggerFactory

val logger: Logger = LoggerFactory.getLogger(MetadataScraper::class.java)

class ExcludedItemException(
    message: String,
) : RuntimeException(message)

inline fun <T> ignoreExcluded(block: () -> T): T? =
    try {
        block()
    } catch (_: ExcludedItemException) {
        null
    }

fun Map<String, Any?>.matchesAnyExclusion(exclusionRules: Map<String, String>): Boolean =
    exclusionRules.any { (key, value) -> this[key] == value }

fun InclusionRules.includes(catalog: CatalogDetails): Boolean =
    catalogs.names.isEmpty() || catalog.name in catalogs.names

/**
 * Skips a catalog by name, or by a property in [sparkSettings], the settings the job opens it with. Spark holds a
 * catalog's properties under its own key, so a rule's key is looked up there. A rule may also give the full Spark
 * key; one naming another catalog never matches this one.
 */
fun ExclusionRules.enforceCatalogExclusionRules(
    catalogName: String,
    sparkSettings: Map<String, Any?>,
) {
    throwIf({ catalogName in catalogs.names }) {
        ExcludedItemException("Catalog `$catalogName` is excluded from indexing due to name matching.")
    }

    // Each rule checked on its own: merged into one map, a default for the same property would replace a config rule
    val catalogKey = sparkCatalogKey(catalogName)
    val ownKey = { key: String -> if (key == catalogKey || key.startsWith("$catalogKey.")) key else "$catalogKey.$key" }
    val rules = catalogs.filterByProperties.entries + defaultRule.filterByProperties.entries
    val matched = rules.firstOrNull { (key, value) -> sparkSettings[ownKey(key)] == value }
    throwIf({ matched != null }) {
        ExcludedItemException(
            "Catalog `$catalogName` is excluded from indexing due to properties matching: ${matched?.key}=${matched?.value}.",
        )
    }
}

fun ExclusionRules.enforceSchemaExclusionRules(
    schema: String,
    props: Map<String, Any?>,
) = throwIf({ props.matchesAnyExclusion(schemas.filterByProperties + defaultRule.filterByProperties) }) {
    ExcludedItemException("Schema `$schema` is excluded from indexing due to properties matching.")
}

fun ExclusionRules.enforceTableExclusionRules(
    table: String,
    props: Map<String, Any?>,
) = throwIf({ props.matchesAnyExclusion(tables.filterByProperties + defaultRule.filterByProperties) }) {
    ExcludedItemException("Table `$table` is excluded from indexing due to properties matching.")
}

inline fun <T> T.throwIf(
    predicate: (T) -> Boolean,
    exception: () -> Throwable,
): T =
    also {
        if (predicate(it)) {
            logger.info(exception().localizedMessage)
            throw exception()
        }
    }
