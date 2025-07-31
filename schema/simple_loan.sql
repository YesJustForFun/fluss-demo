CREATE TABLE IF NOT EXISTS `loan` (
  `id` bigint(20) unsigned NOT NULL AUTO_INCREMENT,
  `loan_id` varchar(32) COLLATE utf8mb4_unicode_ci NOT NULL COMMENT 'loanID',
  `loan_principal` decimal(20, 2) NOT NULL DEFAULT '0.00' COMMENT 'Borrowing principal, 100 to 10000',
  `refunded_principal` decimal(20, 2) NOT NULL DEFAULT '0.00' COMMENT 'Refunded principal amount',
  `loan_status` varchar(32) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'CURRENT' COMMENT 'loan state: CURRENT, LATE, COMPLETED, CLOSED, RESTRUCTURED, CANCELED',
  `created_at` timestamp(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  `updated_at` timestamp(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (`id`),
  UNIQUE KEY `uni_loan_id` (`loan_id`),
  KEY `idx_loan_status` (`loan_status`),
  KEY `idx_created_at` (`created_at`)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COLLATE = utf8mb4_unicode_ci COMMENT = 'Loan table for Fluss demo';