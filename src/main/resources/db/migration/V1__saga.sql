-- The same schema is installed in each physically separate DB for this teaching lab.
-- Each service uses ONLY its own records. No cross-database joins or transactions.
create table orders(id uuid primary key, sku varchar(30) not null, quantity integer not null check(quantity>0), decline boolean not null, status varchar(30) not null);
create table stock(sku varchar(30) primary key, available integer not null check(available>=0));
insert into stock values ('BOOK',20);
create table reservation(order_id uuid primary key, sku varchar(30) not null, quantity integer not null, released boolean not null default false);
create table payment(order_id uuid primary key, approved boolean not null);
create table shipment(order_id uuid primary key);
create table inbox(message_id uuid primary key);
create table outbox(id uuid primary key, topic varchar(60) not null, order_id uuid not null, payload text not null, created_at timestamptz not null default now(), published boolean not null default false);
create index outbox_pending on outbox(created_at,id) where not published;
