create table if not exists piyowa_meta (
    name varchar(96) not null,
    data text not null,
    primary key(name)
);

create table if not exists piyowa_sequences (
    name varchar(96) not null,
    value bigint not null,
    primary key(name)
);

create table if not exists piyowa_groups (
    id bigint not null,
    name varchar(64) not null,
    lookup_name varchar(64) not null,
    nickname text,
    terms text,
    summary text,
    avatar text,
    banner text,
    public_key text not null,
    private_key text not null,
    created bigint not null,
    primary key(id),
    unique(lookup_name)
);

create index if not exists ix_groups_1 on piyowa_groups (created);

create table if not exists piyowa_actors (
    id bigint not null,
    handle varchar(255) not null,
    uri varchar(255) not null,
    inbox varchar(255) not null,
    shared_inbox varchar(255) not null,
    key_id text,
    public_key text not null,
    created bigint not null,
    refreshed bigint not null,
    confirmed bigint not null,
    primary key(id),
    unique(uri)
);

create index if not exists ix_actors_1 on piyowa_actors (handle);

create table if not exists piyowa_follows (
    id bigint not null,
    group_id bigint not null,
    actor_id bigint not null,
    created bigint not null,
    primary key(id),
    unique(group_id,actor_id),
    foreign key (group_id) references piyowa_groups(id) on delete cascade,
    foreign key (actor_id) references piyowa_actors(id) on delete cascade
);

create index if not exists ix_follows_1 on piyowa_follows (actor_id);

create table if not exists piyowa_activities (
    id bigint not null,
    author_id bigint not null,
    activity_type varchar(96) not null,
    object_uri varchar(255) not null,
    public_id varchar(96) not null,
    groups_json text not null,
    updated bigint not null,
    polled bigint not null,
    created bigint not null,
    primary key(id),
    unique(object_uri),
    foreign key (author_id) references piyowa_actors(id) on delete cascade
);

create index if not exists ix_activities_1 on piyowa_activities (author_id);

create table if not exists piyowa_boosts (
    id bigint not null,
    group_id bigint not null,
    actor_id bigint not null,
    activity_id bigint not null,
    summary text,
    content text not null,
    created bigint not null,
    primary key(id),
    unique(group_id,activity_id),
    foreign key (group_id) references piyowa_groups(id) on delete cascade,
    foreign key (actor_id) references piyowa_actors(id) on delete cascade,
    foreign key (activity_id) references piyowa_activities(id) on delete cascade
);

create index if not exists ix_boosts_1 on piyowa_boosts (group_id,created,id);

create index if not exists ix_boosts_2 on piyowa_boosts (activity_id);

create index if not exists ix_boosts_3 on piyowa_boosts (actor_id,created);

create table if not exists piyowa_jobs (
    id bigint not null,
    group_id bigint not null,
    category varchar(96) not null,
    payload bytea not null,
    activity_uri text,
    object_uri text,
    created bigint not null,
    primary key(id),
    foreign key (group_id) references piyowa_groups(id) on delete cascade
);

create index if not exists ix_jobs_1 on piyowa_jobs (group_id);

create table if not exists piyowa_deliveries (
    id bigint not null,
    job_id bigint not null,
    category varchar(96) not null,
    target varchar(255) not null,
    due bigint not null,
    retries bigint not null,
    primary key(id),
    unique(job_id,target),
    foreign key (job_id) references piyowa_jobs(id) on delete cascade
);

create index if not exists ix_deliveries_1 on piyowa_deliveries (target,category,due,id);

create index if not exists ix_deliveries_2 on piyowa_deliveries (due,id);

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
    primary key(url)
);

create index if not exists ix_peers_1 on piyowa_peers (next_at,lease_until);

create table if not exists piyowa_dns (
    host varchar(255) not null,
    ips text not null,
    checked_at bigint not null,
    lock_until bigint not null,
    token varchar(96),
    primary key(host)
);

create index if not exists ix_dns_1 on piyowa_dns (checked_at);

create table if not exists piyowa_notices (
    id bigint not null,
    actor_id bigint not null,
    notice_type varchar(96) not null,
    note text,
    object_uri varchar(255),
    created bigint not null,
    primary key(id),
    foreign key (actor_id) references piyowa_actors(id) on delete cascade
);

create index if not exists ix_notices_1 on piyowa_notices (actor_id,created);

create index if not exists ix_notices_2 on piyowa_notices (object_uri);

create table if not exists piyowa_blocked (
    target varchar(255) not null,
    created bigint not null,
    check_at bigint not null,
    checks bigint not null,
    restore_pending bigint,
    lease_until bigint not null,
    token varchar(96),
    primary key(target)
);

create index if not exists ix_blocked_1 on piyowa_blocked (check_at,lease_until);

create table if not exists piyowa_bans (
    target varchar(255) not null,
    target_type varchar(96) not null,
    groups_json text,
    reason text,
    created bigint not null,
    primary key(target)
);
