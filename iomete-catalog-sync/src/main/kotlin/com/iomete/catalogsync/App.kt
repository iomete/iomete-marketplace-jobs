package com.iomete.catalogsync

import com.iomete.catalogsync.metadata.MetadataScraper
import io.quarkus.runtime.Quarkus
import io.quarkus.runtime.QuarkusApplication
import io.quarkus.runtime.annotations.QuarkusMain
import jakarta.inject.Inject
import jakarta.inject.Singleton
import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory
import scala.collection.JavaConverters

@QuarkusMain
class App : QuarkusApplication {
    private val logger = LoggerFactory.getLogger(this::class.java)

    @Inject
    private lateinit var metadataScraper: MetadataScraper

    override fun run(vararg args: String): Int {
        logger.info("Sync started...")
        metadataScraper.run()
        logger.info("Sync finished...")
        return 0
    }

    companion object {
        @JvmStatic
        fun main(args: Array<String>) {
            Quarkus.run(App::class.java, "")
        }
    }
}

/** Spark's key for a catalog. Its own settings, saved catalog properties among them, sit under `<key>.<setting>`. */
fun sparkCatalogKey(catalogName: String): String = "spark.sql.catalog.$catalogName"

fun SparkSession.settings(): Map<String, String> = JavaConverters.mapAsJavaMap(conf().all)

@Singleton
class SparkSessionProvider {
    private val logger = LoggerFactory.getLogger(this::class.java)

    val sparkSession: SparkSession =
        SparkSession
            .builder()
            .enableHiveSupport()
            .config(sessionConfig)
            .orCreate

    /** Whether the job was launched with settings for [catalogName]. */
    fun isLaunchCatalog(catalogName: String): Boolean = sparkSession.conf().contains(sparkCatalogKey(catalogName))

    /** The Spark settings the job was launched with, holding each launch catalog's own settings. */
    fun launchSettings(): Map<String, String> = sparkSession.settings()

    fun getSession(catalog: CoreClient.CatalogDetails): SparkSession {
        val session =
            sessions.getOrPut(catalog.name) {
                createSparkSession(catalog)
            }

        logger.info("Initialized Spark Session with ID={}", session.sparkContext().applicationId())
        return session
    }

    private fun createSparkSession(catalog: CoreClient.CatalogDetails): SparkSession {
        if (isLaunchCatalog(catalog.name)) {
            logger.info("Using default session for catalog: {}", catalog.name)
            return sparkSession
        }

        logger.info("Initializing session for catalog: {}", catalog.name)
        val session: SparkSession =
            SparkSession
                .builder()
                .config(catalog.sparkProperties)
                .config(sessionConfig)
                .orCreate

        try {
            session.catalog().setCurrentCatalog(catalog.name)
        } catch (e: Exception) {
            logger.error("Failed to set current catalog to ${catalog.name}", e)
            return sparkSession
        }
        return session
    }

    companion object {
        private val sessions: MutableMap<String, SparkSession> = mutableMapOf()
        internal val sessionConfig: Map<String, String> =
            mapOf(
                "spark.sql.extensions" to
                    "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions," +
                    "org.projectnessie.spark.extensions.NessieSparkSessionExtensions",
                // The IOMETE Spark image applies Ranger rules by default, which hide objects from the sync.
                "spark.sql.hive.sessionStateBuilder" to "org.apache.spark.sql.hive.HiveSessionStateBuilder",
            )
    }
}
