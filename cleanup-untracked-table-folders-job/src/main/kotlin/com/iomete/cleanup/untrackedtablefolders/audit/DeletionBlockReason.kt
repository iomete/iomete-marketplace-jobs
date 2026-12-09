package com.iomete.cleanup.untrackedtablefolders.audit

// Why the folders of a database were not deleted. The code is the audit status_reason.
enum class DeletionBlockReason(val code: String) {
    AUDIT_INTEGRITY_LOST("audit_integrity_lost"),
    CLEANUP_ROOT_HAS_NO_VISIBLE_TABLE("cleanup_root_has_no_visible_table"),
    OTHER_DATABASE_STORAGE_UNKNOWN("other_database_storage_unknown"),
    OTHER_TABLE_UNRESOLVED("other_table_unresolved"),
    DELETION_INTENT_NOT_RECORDED("deletion_intent_not_recorded"),

    // The check right before the first delete stopped, for example a read that took too long. No delete was sent.
    DELETION_STOPPED_BEFORE_FIRST_DELETE("deletion_stopped_before_first_delete"),
}
