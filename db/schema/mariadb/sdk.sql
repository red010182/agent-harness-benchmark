-- Harness persistence tables for sdk (database intel_sdk). Generated 2026-11-28 with mariadb-dump --no-data
-- from the tables the harness code creates; see db/README.md.
SET FOREIGN_KEY_CHECKS=0;  -- dump order is alphabetical, FKs may point forward
CREATE TABLE `sdk_session_entry` (
  `id` bigint(20) NOT NULL AUTO_INCREMENT,
  `project_key` varchar(255) NOT NULL,
  `session_id` varchar(64) NOT NULL,
  `subpath` varchar(255) NOT NULL DEFAULT '',
  `uuid` varchar(64) DEFAULT NULL,
  `entry` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL CHECK (json_valid(`entry`)),
  `created_at` timestamp(6) NOT NULL DEFAULT current_timestamp(6),
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_uuid` (`project_key`,`session_id`,`subpath`,`uuid`),
  KEY `k_session` (`project_key`,`session_id`,`subpath`,`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci;
CREATE TABLE `sdk_tool_result` (
  `id` bigint(20) NOT NULL AUTO_INCREMENT,
  `session_id` varchar(64) NOT NULL,
  `tool_use_id` varchar(128) NOT NULL,
  `tool_name` varchar(255) NOT NULL,
  `content` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL CHECK (json_valid(`content`)),
  `created_at` timestamp(6) NOT NULL DEFAULT current_timestamp(6),
  PRIMARY KEY (`id`),
  UNIQUE KEY `tool_use_id` (`tool_use_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci;
SET FOREIGN_KEY_CHECKS=1;
