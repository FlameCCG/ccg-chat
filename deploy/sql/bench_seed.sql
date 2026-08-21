USE `ccg-chat`;

INSERT INTO `groups` (`id`, `name`, `icon`, `status`, `creator_uid`, `group_type`, `is_verify`, `member_count`, `member_version`, `created_at`, `updated_at`)
VALUES ('group-bench-10k', 'Benchmark Group', '', 1, 'bench-sender-0', 1, 0, 10001, 1, NOW(), NOW())
ON DUPLICATE KEY UPDATE `name`=VALUES(`name`);

INSERT IGNORE INTO `group_members` (`group_id`, `user_id`, `role_level`, `join_time`)
VALUES ('group-bench-10k', 'bench-sender-0', 1, NOW());

DELIMITER $$
DROP PROCEDURE IF EXISTS seed_bench_members$$
CREATE PROCEDURE seed_bench_members()
BEGIN
    DECLARE i INT DEFAULT 0;
    WHILE i < 10000 DO
        INSERT IGNORE INTO `group_members` (`group_id`, `user_id`, `role_level`, `join_time`)
        VALUES ('group-bench-10k', CONCAT('bench-user-', i), 3, NOW());
        SET i = i + 1;
    END WHILE;
END$$
DELIMITER ;

CALL seed_bench_members();
DROP PROCEDURE seed_bench_members;
