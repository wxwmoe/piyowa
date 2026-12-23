ALTER TABLE users MODIFY actor varchar(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL;
ALTER TABLE activities MODIFY object varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL;
ALTER TABLE notices MODIFY object varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL;
UPDATE meta SET value='8' WHERE name='schema';
