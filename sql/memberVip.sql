drop table if exists `vip_level_change_record`;
CREATE TABLE `vip_level_change_record` (
    `id` BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键',
    `company_id` BIGINT NOT NULL DEFAULT 0 UNIQUE COMMENT '公司ID',
    `account` VARCHAR(125) NOT NULL DEFAULT "" COMMENT '账号',
    `vip_level_change_at` BIGINT NOT NULL DEFAULT 0 COMMENT 'VIP等级变更时间',
    `create_time` BIGINT NOT NULL DEFAULT 0 COMMENT '创建时间',
    `update_time` BIGINT NOT NULL DEFAULT 0 COMMENT '修改时间',
    INDEX idx_company_id (company_id)
) COMMENT='VIP等级变更记录表';