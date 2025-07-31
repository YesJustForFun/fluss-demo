CREATE TABLE IF NOT EXISTS `bill_count` (
    `user_id` varchar(64) COLLATE utf8mb4_unicode_ci NOT NULL COMMENT 'Business userId',
    `project_id` varchar(32) COLLATE utf8mb4_unicode_ci NOT NULL COMMENT 'Financial project coding',
    `total_bills` int NOT NULL DEFAULT 0 COMMENT 'Total number of bills',
    `current_bills` int NOT NULL DEFAULT 0 COMMENT 'Number of current status bills',
    `late_bills` int NOT NULL DEFAULT 0 COMMENT 'Number of late status bills',
    `completed_bills` int NOT NULL DEFAULT 0 COMMENT 'Number of completed status bills',
    `last_repaid_time` timestamp(3) NULL DEFAULT NULL COMMENT 'Last repayment time',
    `updated_at` timestamp(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT 'Last update time',
    PRIMARY KEY (`user_id`, `project_id`),
    KEY `idx_updated_at` (`updated_at`),
    KEY `idx_last_repaid_time` (`last_repaid_time`)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci COMMENT = 'Bill count feature table for real-time analytics';