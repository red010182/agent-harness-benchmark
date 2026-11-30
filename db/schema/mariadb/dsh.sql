-- Harness persistence tables for dsh (database intel_dsh). Generated 2026-11-28 with mariadb-dump --no-data
-- from the tables the harness code creates; see db/README.md.
SET FOREIGN_KEY_CHECKS=0;  -- dump order is alphabetical, FKs may point forward
CREATE TABLE `dsh_session_event` (
  `id` bigint(20) NOT NULL AUTO_INCREMENT,
  `session_id` varchar(191) NOT NULL,
  `seq` int(11) NOT NULL,
  `type` varchar(128) NOT NULL,
  `event` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL CHECK (json_valid(`event`)),
  `created_at` timestamp(6) NOT NULL DEFAULT current_timestamp(6),
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_seq` (`session_id`,`seq`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci;
CREATE TABLE `dsh_session_header` (
  `session_id` varchar(191) NOT NULL,
  `header` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL CHECK (json_valid(`header`)),
  `created_at` timestamp(6) NOT NULL DEFAULT current_timestamp(6),
  PRIMARY KEY (`session_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci;
SET FOREIGN_KEY_CHECKS=1;
