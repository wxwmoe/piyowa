create table if not exists piyowa_meta (
    name varchar(96) not null,
    data mediumtext not null,
    primary key(name)
) engine=InnoDB row_format=dynamic default charset=utf8mb4 collate=utf8mb4_bin;

create table if not exists piyowa_sequences (
    name varchar(96) not null,
    value bigint not null,
    primary key(name)
) engine=InnoDB row_format=dynamic default charset=utf8mb4 collate=utf8mb4_bin;

create table if not exists piyowa_groups (
    id bigint not null,
    name varchar(64) not null,
    lookup_name varchar(64) not null,
    nickname mediumtext,
    terms mediumtext,
    summary mediumtext,
    avatar mediumtext,
    banner mediumtext,
    public_key mediumtext not null,
    private_key mediumtext not null,
    created bigint not null,
    primary key(id),
    unique(lookup_name),
    index ix_groups_1 (created)
) engine=InnoDB row_format=dynamic default charset=utf8mb4 collate=utf8mb4_bin;

create table if not exists piyowa_actors (
    id bigint not null,
    handle varchar(255) not null,
    uri varchar(255) not null,
    inbox varchar(255) not null,
    shared_inbox varchar(255) not null,
    key_id mediumtext,
    public_key mediumtext not null,
    created bigint not null,
    refreshed bigint not null,
    confirmed bigint not null,
    primary key(id),
    unique(uri),
    index ix_actors_1 (handle)
) engine=InnoDB row_format=dynamic default charset=utf8mb4 collate=utf8mb4_bin;

create table if not exists piyowa_follows (
    id bigint not null,
    group_id bigint not null,
    actor_id bigint not null,
    created bigint not null,
    primary key(id),
    unique(group_id,actor_id),
    foreign key (group_id) references piyowa_groups(id) on delete cascade,
    foreign key (actor_id) references piyowa_actors(id) on delete cascade,
    index ix_follows_1 (actor_id)
) engine=InnoDB row_format=dynamic default charset=utf8mb4 collate=utf8mb4_bin;

create table if not exists piyowa_activities (
    id bigint not null,
    author_id bigint not null,
    activity_type varchar(96) not null,
    object_uri varchar(255) not null,
    public_id varchar(96) not null,
    groups_json mediumtext not null,
    updated bigint not null,
    polled bigint not null,
    created bigint not null,
    primary key(id),
    unique(object_uri),
    foreign key (author_id) references piyowa_actors(id) on delete cascade,
    index ix_activities_1 (author_id)
) engine=InnoDB row_format=dynamic default charset=utf8mb4 collate=utf8mb4_bin;

create table if not exists piyowa_boosts (
    id bigint not null,
    group_id bigint not null,
    actor_id bigint not null,
    activity_id bigint not null,
    summary mediumtext,
    content mediumtext not null,
    created bigint not null,
    primary key(id),
    unique(group_id,activity_id),
    foreign key (group_id) references piyowa_groups(id) on delete cascade,
    foreign key (actor_id) references piyowa_actors(id) on delete cascade,
    foreign key (activity_id) references piyowa_activities(id) on delete cascade,
    index ix_boosts_1 (group_id,created,id),
    index ix_boosts_2 (activity_id),
    index ix_boosts_3 (actor_id,created)
) engine=InnoDB row_format=dynamic default charset=utf8mb4 collate=utf8mb4_bin;

create table if not exists piyowa_jobs (
    id bigint not null,
    group_id bigint not null,
    category varchar(96) not null,
    payload mediumblob not null,
    activity_uri mediumtext,
    object_uri mediumtext,
    created bigint not null,
    primary key(id),
    foreign key (group_id) references piyowa_groups(id) on delete cascade,
    index ix_jobs_1 (group_id)
) engine=InnoDB row_format=dynamic default charset=utf8mb4 collate=utf8mb4_bin;

create table if not exists piyowa_deliveries (
    id bigint not null,
    job_id bigint not null,
    category varchar(96) not null,
    target varchar(255) not null,
    due bigint not null,
    retries bigint not null,
    primary key(id),
    unique(job_id,target),
    foreign key (job_id) references piyowa_jobs(id) on delete cascade,
    index ix_deliveries_1 (target,category,due,id),
    index ix_deliveries_2 (due,id)
) engine=InnoDB row_format=dynamic default charset=utf8mb4 collate=utf8mb4_bin;

create table if not exists piyowa_peers (
    url varchar(255) not null,
    fails bigint not null,
    fail_since bigint not null,
    retry_at bigint not null,
    next_at bigint,
    follow_at bigint,
    notice_at bigint,
    announce_at bigint,
    relay_at bigint,
    idle_since bigint not null,
    lease_until bigint not null,
    token varchar(96),
    primary key(url),
    index ix_peers_1 (next_at,lease_until)
) engine=InnoDB row_format=dynamic default charset=utf8mb4 collate=utf8mb4_bin;

create table if not exists piyowa_dns (
    host varchar(255) not null,
    ips mediumtext not null,
    checked_at bigint not null,
    lock_until bigint not null,
    token varchar(96),
    primary key(host),
    index ix_dns_1 (checked_at)
) engine=InnoDB row_format=dynamic default charset=utf8mb4 collate=utf8mb4_bin;

create table if not exists piyowa_notices (
    id bigint not null,
    actor_id bigint not null,
    notice_type varchar(96) not null,
    note mediumtext,
    object_uri varchar(255),
    created bigint not null,
    primary key(id),
    foreign key (actor_id) references piyowa_actors(id) on delete cascade,
    index ix_notices_1 (actor_id,created),
    index ix_notices_2 (object_uri)
) engine=InnoDB row_format=dynamic default charset=utf8mb4 collate=utf8mb4_bin;

create table if not exists piyowa_blocked (
    target varchar(255) not null,
    created bigint not null,
    check_at bigint not null,
    checks bigint not null,
    restore_pending bigint,
    lease_until bigint not null,
    token varchar(96),
    primary key(target),
    index ix_blocked_1 (check_at,lease_until)
) engine=InnoDB row_format=dynamic default charset=utf8mb4 collate=utf8mb4_bin;

create table if not exists piyowa_bans (
    target varchar(255) not null,
    target_type varchar(96) not null,
    groups_json mediumtext,
    reason mediumtext,
    created bigint not null,
    primary key(target)
) engine=InnoDB row_format=dynamic default charset=utf8mb4 collate=utf8mb4_bin;
