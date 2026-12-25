package com.iomete.catalogsync.config

import com.iomete.catalogsync.CoreClient
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertDoesNotThrow
import org.junit.jupiter.api.assertThrows

class RulesHelperTest {

    @Test
    fun `enforceCatalogExclusionRules should throw exception for excluded catalog name`() {
        val exclusionRules = ExclusionRules(catalogs = CatalogExclusionRule(names = listOf("excluded_catalog")))
        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules("excluded_catalog", emptyMap())
        }
    }

    @Test
    fun `enforceCatalogExclusionRules should not throw exception for non-excluded catalog`() {
        val exclusionRules = ExclusionRules(catalogs = CatalogExclusionRule(names = listOf("excluded_catalog")))
        assertDoesNotThrow {
            exclusionRules.enforceCatalogExclusionRules("included_catalog", emptyMap())
        }
    }

    @Test
    fun `enforceCatalogExclusionRules should throw exception for matching properties`() {
        val exclusionRules = ExclusionRules(
            catalogs = CatalogExclusionRule(
                filterByProperties = mapOf("key" to "value")
            )
        )
        val settings = mapOf("spark.sql.catalog.test_catalog.key" to "value")

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules("test_catalog", settings)
        }
    }

    @Test
    fun `enforceCatalogExclusionRules does not match a key outside the catalog's own settings`() {
        val exclusionRules = ExclusionRules(catalogs = CatalogExclusionRule(filterByProperties = mapOf("key" to "value")))

        assertDoesNotThrow {
            exclusionRules.enforceCatalogExclusionRules("sales", mapOf("key" to "value"))
        }
    }

    @Test
    fun `enforceCatalogExclusionRules does not match another catalog's property`() {
        val exclusionRules = ExclusionRules(catalogs = CatalogExclusionRule(filterByProperties = mapOf("key" to "value")))

        assertDoesNotThrow {
            exclusionRules.enforceCatalogExclusionRules("sales", mapOf("spark.sql.catalog.finance.key" to "value"))
        }
    }

    @Test
    fun `enforceCatalogExclusionRules matches a rule given with the catalog's full Spark key`() {
        val exclusionRules = ExclusionRules(
            catalogs = CatalogExclusionRule(filterByProperties = mapOf("spark.sql.catalog.sales.key" to "value"))
        )

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules("sales", mapOf("spark.sql.catalog.sales.key" to "value"))
        }
    }

    @Test
    fun `enforceCatalogExclusionRules does not apply a full-key rule for another catalog`() {
        val exclusionRules = ExclusionRules(
            catalogs = CatalogExclusionRule(filterByProperties = mapOf("spark.sql.catalog.finance.key" to "value"))
        )
        val settings = mapOf(
            "spark.sql.catalog.sales.key" to "value",
            "spark.sql.catalog.finance.key" to "value",
        )

        assertDoesNotThrow {
            exclusionRules.enforceCatalogExclusionRules("sales", settings)
        }
        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules("finance", settings)
        }
    }

    @Test
    fun `enforceCatalogExclusionRules does not apply a full-key rule for a catalog whose name starts with this one's`() {
        val exclusionRules = ExclusionRules(
            catalogs = CatalogExclusionRule(filterByProperties = mapOf("spark.sql.catalog.sales_eu.key" to "value"))
        )

        assertDoesNotThrow {
            exclusionRules.enforceCatalogExclusionRules("sales", mapOf("spark.sql.catalog.sales_eu.key" to "value"))
        }
    }

    @Test
    fun `enforceCatalogExclusionRules keeps a full-key rule when the default checks the same property`() {
        val exclusionRules = ExclusionRules(
            catalogs = CatalogExclusionRule(
                filterByProperties = mapOf("spark.sql.catalog.sales.iomete.governance.index" to "true")
            ),
            defaultRule = DefaultRule(filterByProperties = mapOf("iomete.governance.index" to "false")),
        )

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules(
                "sales", mapOf("spark.sql.catalog.sales.iomete.governance.index" to "true")
            )
        }
        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules(
                "sales", mapOf("spark.sql.catalog.sales.iomete.governance.index" to "false")
            )
        }
    }

    @Test
    fun `enforceCatalogExclusionRules keeps a catalog rule when the default gives the same key another value`() {
        val exclusionRules = ExclusionRules(
            catalogs = CatalogExclusionRule(filterByProperties = mapOf("x" to "true")),
            defaultRule = DefaultRule(filterByProperties = mapOf("x" to "false")),
        )

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules("cat", mapOf("spark.sql.catalog.cat.x" to "true"))
        }
        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules("cat", mapOf("spark.sql.catalog.cat.x" to "false"))
        }
    }

    @Test
    fun `enforceCatalogExclusionRules matches a rule on the catalog's own Spark key`() {
        val exclusionRules = ExclusionRules(
            catalogs = CatalogExclusionRule(
                filterByProperties = mapOf("spark.sql.catalog.pg" to "org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog")
            )
        )
        val settings = mapOf("spark.sql.catalog.pg" to "org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog")

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules("pg", settings)
        }
    }

    @Test
    fun `enforceCatalogExclusionRules names the matched rule in the exclusion message`() {
        val exclusionRules = ExclusionRules(
            defaultRule = DefaultRule(filterByProperties = mapOf("iomete.governance.index" to "false"))
        )

        val error = assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules(
                "sales", mapOf("spark.sql.catalog.sales.iomete.governance.index" to "false")
            )
        }
        assertEquals(
            "Catalog `sales` is excluded from indexing due to properties matching: iomete.governance.index=false.",
            error.message,
        )
    }

    @Test
    fun `enforceSchemaExclusionRules should throw exception for matching properties`() {
        val exclusionRules = ExclusionRules(schemas = GeneralFilter(filterByProperties = mapOf("key" to "value")))
        val schema = "excluded_schema"
        val props = mapOf("key" to "value")

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceSchemaExclusionRules(schema, props)
        }
    }

    @Test
    fun `enforceTableExclusionRules should throw exception for matching properties`() {
        val exclusionRules = ExclusionRules(tables = GeneralFilter(filterByProperties = mapOf("key" to "value")))
        val table = "excluded_table"
        val props = mapOf("key" to "value")

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceTableExclusionRules(table, props)
        }
    }

    @Test
    fun `default rule should be applied to all enforcement functions`() {
        val exclusionRules = ExclusionRules(
            defaultRule = DefaultRule(
                filterByProperties = mapOf("iomete.governance.index" to "false")
            )
        )
        val settings = mapOf("spark.sql.catalog.test_catalog.iomete.governance.index" to "false")
        val schemaProps = mapOf("iomete.governance.index" to "false")
        val tableProps = mapOf("iomete.governance.index" to "false")

        assertThrows<ExcludedItemException>("Catalog should be excluded by default rule") {
            exclusionRules.enforceCatalogExclusionRules("test_catalog", settings)
        }

        assertThrows<ExcludedItemException>("Schema should be excluded by default rule") {
            exclusionRules.enforceSchemaExclusionRules("test_schema", schemaProps)
        }

        assertThrows<ExcludedItemException>("Table should be excluded by default rule") {
            exclusionRules.enforceTableExclusionRules("test_table", tableProps)
        }
    }

    @Test
    fun `ignoreExcluded returns value when block does not throw`() {
        val result = ignoreExcluded { "hello" }
        assertEquals("hello", result)
    }

    @Test
    fun `ignoreExcluded returns null when ExcludedItemException is thrown`() {
        val result = ignoreExcluded { throw ExcludedItemException("excluded") }
        assertNull(result)
    }

    @Test
    fun `ignoreExcluded propagates non-exclusion exceptions`() {
        assertThrows<RuntimeException> {
            ignoreExcluded { throw RuntimeException("unexpected") }
        }
    }

    @Test
    fun `includes every catalog when the names list is empty`() {
        val inclusionRules = InclusionRules()
        val catalog = CoreClient.CatalogDetails(name = "any_catalog", type = emptyList())

        assertTrue(inclusionRules.includes(catalog))
    }

    @Test
    fun `includes a listed catalog`() {
        val inclusionRules = InclusionRules(catalogs = CatalogInclusionRule(names = listOf("first", "second")))
        val catalog = CoreClient.CatalogDetails(name = "second", type = emptyList())

        assertTrue(inclusionRules.includes(catalog))
    }

    @Test
    fun `does not include a catalog that is not listed`() {
        val inclusionRules = InclusionRules(catalogs = CatalogInclusionRule(names = listOf("wanted")))
        val catalog = CoreClient.CatalogDetails(name = "other", type = emptyList())

        assertFalse(inclusionRules.includes(catalog))
    }

    @Test
    fun `inclusion is case-sensitive for names`() {
        val inclusionRules = InclusionRules(catalogs = CatalogInclusionRule(names = listOf("wanted")))
        val catalog = CoreClient.CatalogDetails(name = "Wanted", type = emptyList())

        assertFalse(inclusionRules.includes(catalog))
    }

    @Test
    fun `enforceCatalogExclusionRules is case-sensitive for names`() {
        val exclusionRules = ExclusionRules(catalogs = CatalogExclusionRule(names = listOf("excluded_catalog")))
        assertDoesNotThrow {
            exclusionRules.enforceCatalogExclusionRules("Excluded_Catalog", emptyMap())
        }
    }

    @Test
    fun `enforceCatalogExclusionRules with empty names list does not exclude`() {
        val exclusionRules = ExclusionRules(catalogs = CatalogExclusionRule(names = emptyList()))
        assertDoesNotThrow {
            exclusionRules.enforceCatalogExclusionRules("any_catalog", emptyMap())
        }
    }

    @Test
    fun `enforceCatalogExclusionRules matches any name in the list`() {
        val exclusionRules = ExclusionRules(catalogs = CatalogExclusionRule(names = listOf("first", "second")))
        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules("second", emptyMap())
        }
    }

    @Test
    fun `enforceCatalogExclusionRules does not throw when property value differs`() {
        val exclusionRules = ExclusionRules(
            catalogs = CatalogExclusionRule(filterByProperties = mapOf("key" to "expected_value"))
        )
        val settings = mapOf("spark.sql.catalog.cat.key" to "different_value")

        assertDoesNotThrow {
            exclusionRules.enforceCatalogExclusionRules("cat", settings)
        }
    }

    @Test
    fun `enforceCatalogExclusionRules does not throw when property key is absent`() {
        val exclusionRules = ExclusionRules(
            catalogs = CatalogExclusionRule(filterByProperties = mapOf("missing_key" to "value"))
        )
        val settings = mapOf("spark.sql.catalog.cat.other_key" to "value")

        assertDoesNotThrow {
            exclusionRules.enforceCatalogExclusionRules("cat", settings)
        }
    }

    @Test
    fun `enforceCatalogExclusionRules throws when one of multiple filter properties matches`() {
        val exclusionRules = ExclusionRules(
            catalogs = CatalogExclusionRule(
                filterByProperties = mapOf("k1" to "v1", "k2" to "v2")
            )
        )
        val settings = mapOf("spark.sql.catalog.cat.k1" to "v1", "spark.sql.catalog.cat.k2" to "v2")

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules("cat", settings)
        }
    }

    @Test
    fun `enforceCatalogExclusionRules throws on partial filter match due to any semantics`() {
        val exclusionRules = ExclusionRules(
            catalogs = CatalogExclusionRule(
                filterByProperties = mapOf("k1" to "v1", "k2" to "v2")
            )
        )
        val settings = mapOf("spark.sql.catalog.cat.k1" to "v1")

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules("cat", settings)
        }
    }

    @Test
    fun `enforceSchemaExclusionRules does not throw when no properties match`() {
        val exclusionRules = ExclusionRules(schemas = GeneralFilter(filterByProperties = mapOf("key" to "value")))

        assertDoesNotThrow {
            exclusionRules.enforceSchemaExclusionRules("schema1", mapOf("other" to "data"))
        }
    }

    @Test
    fun `enforceSchemaExclusionRules default rule governance index false triggers exclusion`() {
        val exclusionRules = ExclusionRules(
            defaultRule = DefaultRule(filterByProperties = mapOf("iomete.governance.index" to "false"))
        )

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceSchemaExclusionRules("schema1", mapOf("iomete.governance.index" to "false"))
        }
    }

    @Test
    fun `enforceSchemaExclusionRules governance index true does not trigger exclusion`() {
        val exclusionRules = ExclusionRules(
            defaultRule = DefaultRule(filterByProperties = mapOf("iomete.governance.index" to "false"))
        )

        assertDoesNotThrow {
            exclusionRules.enforceSchemaExclusionRules("schema1", mapOf("iomete.governance.index" to "true"))
        }
    }

    @Test
    fun `enforceTableExclusionRules does not throw when no properties match`() {
        val exclusionRules = ExclusionRules(tables = GeneralFilter(filterByProperties = mapOf("hidden" to "true")))

        assertDoesNotThrow {
            exclusionRules.enforceTableExclusionRules("tbl", mapOf("hidden" to "false"))
        }
    }

    @Test
    fun `enforceTableExclusionRules default rule excludes table`() {
        val exclusionRules = ExclusionRules(
            defaultRule = DefaultRule(filterByProperties = mapOf("iomete.governance.index" to "false"))
        )

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceTableExclusionRules("tbl", mapOf("iomete.governance.index" to "false"))
        }
    }

    @Test
    fun `enforceTableExclusionRules hidden property exclusion`() {
        val exclusionRules = ExclusionRules(tables = GeneralFilter(filterByProperties = mapOf("hidden" to "true")))

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceTableExclusionRules("tbl", mapOf("hidden" to "true"))
        }
    }

    @Test
    fun `default rule merges with catalog-specific rules - both enforced`() {
        val exclusionRules = ExclusionRules(
            catalogs = CatalogExclusionRule(filterByProperties = mapOf("custom" to "exclude")),
            defaultRule = DefaultRule(filterByProperties = mapOf("default_key" to "default_val"))
        )

        // Excluded by default rule
        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules("cat", mapOf("spark.sql.catalog.cat.default_key" to "default_val"))
        }

        // Excluded by catalog-specific rule
        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules("cat", mapOf("spark.sql.catalog.cat.custom" to "exclude"))
        }
    }

    @Test
    fun `default rule merges with schema-specific rules`() {
        val exclusionRules = ExclusionRules(
            schemas = GeneralFilter(filterByProperties = mapOf("schema_key" to "exclude")),
            defaultRule = DefaultRule(filterByProperties = mapOf("default_key" to "default_val"))
        )

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceSchemaExclusionRules("sch", mapOf("default_key" to "default_val"))
        }

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceSchemaExclusionRules("sch", mapOf("schema_key" to "exclude"))
        }
    }

    @Test
    fun `default rule merges with table-specific rules`() {
        val exclusionRules = ExclusionRules(
            tables = GeneralFilter(filterByProperties = mapOf("table_key" to "exclude")),
            defaultRule = DefaultRule(filterByProperties = mapOf("default_key" to "default_val"))
        )

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceTableExclusionRules("tbl", mapOf("default_key" to "default_val"))
        }

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceTableExclusionRules("tbl", mapOf("table_key" to "exclude"))
        }
    }

    @Test
    fun `default rule alone is still enforced`() {
        val exclusionRules = ExclusionRules(
            defaultRule = DefaultRule(filterByProperties = mapOf("governance" to "false"))
        )

        assertThrows<ExcludedItemException> {
            exclusionRules.enforceCatalogExclusionRules("cat", mapOf("spark.sql.catalog.cat.governance" to "false"))
        }
    }

    @Test
    fun `no default rule and no specific rules excludes nothing`() {
        val exclusionRules = ExclusionRules(
            defaultRule = DefaultRule(filterByProperties = emptyMap())
        )

        assertDoesNotThrow {
            exclusionRules.enforceCatalogExclusionRules("cat", mapOf("spark.sql.catalog.cat.anything" to "value"))
        }

        assertDoesNotThrow {
            exclusionRules.enforceSchemaExclusionRules("sch", mapOf("anything" to "value"))
        }

        assertDoesNotThrow {
            exclusionRules.enforceTableExclusionRules("tbl", mapOf("anything" to "value"))
        }
    }

    @Test
    fun `matchesAnyExclusion empty properties vs non-empty rules returns false`() {
        val properties: Map<String, Any?> = emptyMap()
        val rules = mapOf("key" to "value")
        assertFalse(properties.matchesAnyExclusion(rules))
    }

    @Test
    fun `matchesAnyExclusion non-empty properties vs empty rules returns false`() {
        val properties: Map<String, Any?> = mapOf("key" to "value")
        val rules: Map<String, String> = emptyMap()
        assertFalse(properties.matchesAnyExclusion(rules))
    }

    @Test
    fun `matchesAnyExclusion matching key but null value returns false`() {
        val properties: Map<String, Any?> = mapOf("key" to null)
        val rules = mapOf("key" to "value")
        assertFalse(properties.matchesAnyExclusion(rules))
    }

    @Test
    fun `matchesAnyExclusion matching key and value returns true`() {
        val properties: Map<String, Any?> = mapOf("key" to "value")
        val rules = mapOf("key" to "value")
        assertTrue(properties.matchesAnyExclusion(rules))
    }
}
