package com.iomete.cleanup.untrackedtablefolders

import com.iomete.cleanup.untrackedtablefolders.config.ApplicationConfig
import com.iomete.cleanup.untrackedtablefolders.logging.SafeLogger
import com.iomete.cleanup.untrackedtablefolders.service.CleanupUntrackedTableFoldersService
import io.quarkus.runtime.Quarkus
import io.quarkus.runtime.QuarkusApplication
import io.quarkus.runtime.annotations.QuarkusMain
import jakarta.inject.Inject

@QuarkusMain
class App : QuarkusApplication {
    private val logger = SafeLogger.getLogger(App::class.java)

    @Inject
    lateinit var config: ApplicationConfig

    @Inject
    lateinit var cleanupService: CleanupUntrackedTableFoldersService

    // A failure is logged here, sanitized, and exits with 1. Quarkus would log an exception with its raw messages and
    // would not catch an Error at all.
    override fun run(vararg args: String): Int {
        logger.info("Cleanup untracked table folders job started")

        return try {
            // This release reports only: deletion cannot prove that no table outside the job's view owns a folder.
            // Checked before the cleanup service is used, so a refused run reads no catalog or storage and writes no
            // audit row. The deletion code stays for a later release.
            if (!config.dryRun || config.deleteEnabled) {
                logger.error(
                    "Deletion mode is not available in this release. The run stopped before reading any catalog or storage, " +
                        "and nothing was deleted. Set dry_run=true and delete_enabled=false. " +
                        "Configured: dry_run=${config.dryRun}, delete_enabled=${config.deleteEnabled}."
                )
                return 1
            }
            cleanupService.run()
            logger.info("Cleanup untracked table folders job finished")
            0
        } catch (error: Throwable) {
            logger.error("Cleanup untracked table folders job failed", error)
            1
        }
    }

    companion object {
        @JvmStatic
        fun main(args: Array<String>) {
            Quarkus.run(App::class.java, *args)
        }
    }
}
