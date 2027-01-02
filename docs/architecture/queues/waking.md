---
title: Waking
sidebar_position: 3
description: "A subscription claims while its claims come back full, and otherwise waits its poll interval, which a publish of the same broker or a notification cuts short."
---

import {Diagram} from '@site/src/components/Diagrams';

export const words = {
  "title": "A subscription's claim loop, and what ends its wait before the poll interval",
  "text": "The diagram as text",
  "claim": ["Claim", "a row per free", "worker, or a batch"],
  "full": ["Did the claim", "fill its limit?"],
  "wait": ["Wait", "the poll interval,", "or less when woken"],
  "publish": ["A publish of this", "broker into the", "table and group"],
  "reconnect": ["The listening", "connection is back:", "wakes them all"],
  "notification": ["A notification on", "the table's channel,", "on PostgreSQL"],
  "writer": ["Another process,", "a trigger: pg_notify", "(channel, group)"],
  "floor": ["The poll interval stays the floor under every wake-up:", "one second unless the broker or the subscription sets one"],
  "filled": "full",
  "fewer": "fewer rows",
  "commit": "at commit"
};

# Waking

A subscription claims while its claims come back full, and otherwise waits its poll interval, which
a publish of the same broker or a notification cuts short.

<Diagram name="waking" words={words} />

A subscription claims when the runtime polls its stream. A claim that filled its limit is followed
by the next one at once, so a backlog drains without waiting. A claim that found fewer rows than it
asked for means the queue is empty for now, and the subscription waits. A claim that fails reaches
the stream as an error item, and the next one waits one second, so a database out of reach cannot
spin the loop.

A publish through the broker wakes the subscriptions of its table on the same broker: a
[`Repository`](api:ruststream_sqlx::Repository), a route, a reply, and a message a test publishes
through the harness. In a table with groups it wakes the subscriptions of its own group alone. A
subscription busy with a claim keeps the wake-up for its next wait, which then returns at once. The
wake-up costs a publish one atomic operation per subscription it wakes, and a subscription nothing
per message. A row the service writes itself, with its own SQL or through a handler's `Tx`, wakes
nobody: it waits for the poll interval, or for a notification.

In a table whose groups keep their order, and where rows share an advisory lock key, a settlement
ends the wait too. One row of such a group or key is in work at a time, so a claim for a free worker
or for a batch may find nothing while it is held, and the settlement that frees it brings the next
row at once. A delivery dropped unsettled counts once its row is released. A row another process
settles is found at the poll interval, or by a notification. In the advisory lock form, a claim that
lost its row to another claim is repeated at once, up to eight times in a row.

## A database clock that is ahead

The database stamps a new row with its own time, and the subscription claims by its host's clock.
Where the database is ahead, a woken claim arrives before the row is due. A woken claim that takes
fewer rows than it asked for therefore claims once more when the difference has passed since the
last wake, and never later than the poll interval. A clock coarser than that wait, such as one in
whole seconds, can still read an earlier time: the claim is then repeated, each wait twice the last.
The subscription learns the difference from the database's clock, asked at most once a minute, and
only after such a claim. Where the clocks agree or the database is behind, the claim has seen every
announced row and nothing more happens.

A row can so arrive as late as the clocks differ. Two cases still wait for the poll: a row whose
time another host stamped with a clock that is ahead, and a column without fractions of a second,
which rounds up by as much as half a second. A clock that drifts or steps within the minute leaves
the difference outdated by that step: a row may wait for the poll until the next question.

## LISTEN/NOTIFY

On PostgreSQL, [`listen_notify`](api:ruststream_sqlx::SqlxBroker::listen_notify) makes subscriptions
in other processes wake too. The broker takes one connection of the pool at connect and keeps it
until shutdown, listening there. Each subscription listens on its table's channel before its first
claim: the table's name, qualified with its schema where it has one, as in `app.jobs`. Each publish
of the broker runs `SELECT pg_notify(channel, group)` on the connection that wrote the row, right
after the write; a notification with an empty payload wakes every subscription of the table. A
notification that fails is logged, and the publish still succeeds: the poll interval reaches the
row.

PostgreSQL delivers a notification when its transaction commits, so a woken subscription finds the
row visible. A notification sent while the listening connection was lost is gone: the broker
connects again and wakes every subscription once. Channel names keep 63 bytes, so a subscription to
a table whose qualified name is longer stops at startup. The switch costs one connection for the
broker's life and one more statement per publish. A transaction that notifies also takes a lock
global to the server at commit, so notifying commits run one after another, which limits many
concurrent writers. On another database `listen_notify` does not compile.

The server documents the mechanism on
[`NOTIFY`](https://www.postgresql.org/docs/current/sql-notify.html): delivery at commit, a payload
under 8000 bytes, and the 63-byte limit on
[identifiers](https://www.postgresql.org/docs/current/sql-syntax-lexical.html#SQL-SYNTAX-IDENTIFIERS).
The commit lock is described by the PostgreSQL developers on the
[mailing list](https://www.postgresql.org/message-id/24269.1572279925%40sss.pgh.pa.us).
