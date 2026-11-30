-- Harness persistence tables for da (database intel_da). Generated 2026-11-28 with mariadb-dump --no-data
-- from the tables the harness code creates; see db/README.md.
SET FOREIGN_KEY_CHECKS=0;  -- dump order is alphabetical, FKs may point forward
CREATE TABLE `checkpoint_blobs` (
  `thread_id` varchar(191) NOT NULL,
  `checkpoint_ns` varchar(191) NOT NULL DEFAULT '',
  `channel` varchar(191) NOT NULL,
  `version` varchar(64) NOT NULL,
  `type` varchar(32) NOT NULL,
  `blob_data` longblob DEFAULT NULL,
  PRIMARY KEY (`thread_id`,`checkpoint_ns`,`channel`,`version`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci;
CREATE TABLE `checkpoint_writes` (
  `thread_id` varchar(191) NOT NULL,
  `checkpoint_ns` varchar(191) NOT NULL DEFAULT '',
  `checkpoint_id` varchar(64) NOT NULL,
  `task_id` varchar(191) NOT NULL,
  `idx` int(11) NOT NULL,
  `channel` varchar(191) NOT NULL,
  `type` varchar(32) DEFAULT NULL,
  `blob_data` longblob DEFAULT NULL,
  `task_path` varchar(512) NOT NULL DEFAULT '',
  PRIMARY KEY (`thread_id`,`checkpoint_ns`,`checkpoint_id`,`task_id`,`idx`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci;
CREATE TABLE `checkpoints` (
  `thread_id` varchar(191) NOT NULL,
  `checkpoint_ns` varchar(191) NOT NULL DEFAULT '',
  `checkpoint_id` varchar(64) NOT NULL,
  `parent_checkpoint_id` varchar(64) DEFAULT NULL,
  `type` varchar(32) NOT NULL,
  `checkpoint` longblob NOT NULL,
  `metadata_type` varchar(32) NOT NULL,
  `metadata` longblob NOT NULL,
  PRIMARY KEY (`thread_id`,`checkpoint_ns`,`checkpoint_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci;
SET FOREIGN_KEY_CHECKS=1;
