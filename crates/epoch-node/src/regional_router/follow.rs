//! A bounded read session. The HTTP body owns the cursor and all pending work.

use std::{io, sync::Arc, time::Duration};

use axum::{
    body::{Body, Bytes},
    extract::Query,
    http::{HeaderMap, Request},
    response::{IntoResponse, Response},
};
use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep, timeout_at};

use super::{
    RegionalResourcePath, RegionalRouterError, RegionalRouterState, TenantScope,
    prepare_read_metadata, resolve_local_route, validate_fences,
};
use crate::{
    stream_tablet::StreamTabletRecordResponse,
    tablet_http::{TabletReadMetadata, serialize_u64_as_decimal},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FollowQuery {
    offset: u64,
    frames: u16,
}

#[derive(Serialize)]
struct Frame {
    #[serde(flatten)]
    read: TabletReadMetadata,
    #[serde(serialize_with = "serialize_u64_as_decimal")]
    resource_generation: u64,
    #[serde(serialize_with = "serialize_u64_as_decimal")]
    tablet_epoch: u64,
    shard_index: u32,
    #[serde(serialize_with = "serialize_u64_as_decimal")]
    next_offset: u64,
    record: Option<StreamTabletRecordResponse>,
}

struct Follow {
    state: RegionalRouterState,
    path: RegionalResourcePath,
    headers: HeaderMap,
    cursor: FollowQuery,
    idle: bool,
}

impl Follow {
    async fn next(&mut self) -> Result<Bytes, RegionalRouterError> {
        if self.idle {
            sleep(Duration::from_millis(500)).await;
        }
        let (route, shard) = resolve_local_route(&self.state.directory, &self.path)?;
        validate_fences(&route, &self.headers)?;
        let tenant = TenantScope::new(
            &self.path.organization,
            &self.path.project,
            &self.path.environment,
            &self.path.namespace,
        )
        .ok();
        let read = prepare_read_metadata(
            &self.state,
            &route,
            &self.headers,
            true,
            tenant.as_ref(),
            "stream",
        )
        .await?
        .ok_or_else(|| RegionalRouterError::invalid("follow requires linearizable reads"))?;

        // A placement change during ReadIndex must never authorize a different tablet.
        let (current, _) = resolve_local_route(&self.state.directory, &self.path)?;
        validate_fences(&current, &self.headers)?;
        let service = route
            .stream_service()
            .ok_or_else(|| RegionalRouterError::invalid("expected a Stream tablet"))?;
        if !current
            .stream_service()
            .is_some_and(|other| Arc::ptr_eq(&service, &other))
        {
            return Err(RegionalRouterError::unavailable(
                "Stream tablet changed during follow",
            ));
        }
        let record = service
            .follow_next(self.cursor.offset)
            .map_err(RegionalRouterError::invalid)?;
        self.idle = record.is_none();
        if let Some(record) = &record {
            self.cursor.offset = record
                .offset
                .checked_add(1)
                .ok_or_else(|| RegionalRouterError::unavailable("Stream offset overflow"))?;
        }
        let descriptor = &route.metadata().descriptor;
        let frame = Frame {
            read,
            resource_generation: descriptor.resource_generation,
            tablet_epoch: descriptor.tablet_epoch,
            shard_index: shard,
            next_offset: self.cursor.offset,
            record: record.map(|value| StreamTabletRecordResponse::with_partition(value, shard)),
        };
        let mut line = serde_json::to_vec(&frame)
            .map_err(|error| RegionalRouterError::unavailable(error.to_string()))?;
        line.push(b'\n');
        if line.len() > 16 << 20 {
            return Err(RegionalRouterError::unavailable(
                "Stream frame exceeds 16 MiB",
            ));
        }
        self.cursor.frames -= 1;
        Ok(line.into())
    }
}

pub(super) async fn open(
    state: RegionalRouterState,
    path: RegionalResourcePath,
    request: Request<Body>,
) -> Result<Response, RegionalRouterError> {
    let Query(cursor) = Query::<FollowQuery>::try_from_uri(request.uri())
        .map_err(|error| RegionalRouterError::invalid(error.to_string()))?;
    if !(1..=64).contains(&cursor.frames) {
        return Err(RegionalRouterError::invalid(
            "frames must be between 1 and 64",
        ));
    }
    let mut session = Follow {
        state,
        path,
        headers: request.into_parts().0.headers,
        cursor,
        idle: false,
    };
    // Preserve structured HTTP failures until the response has started.
    let first = session.next().await?;
    let deadline = Instant::now() + Duration::from_secs(60);
    let rest = stream::try_unfold(session, move |mut session| async move {
        if session.cursor.frames == 0 {
            return Ok::<_, io::Error>(None);
        }
        let line = timeout_at(deadline, session.next())
            .await
            .map_err(io::Error::other)?
            .map_err(|error| io::Error::other(error.body.message))?;
        Ok(Some((line, session)))
    });
    let body = Body::from_stream(stream::once(async move { Ok(first) }).chain(rest));
    Ok((
        [
            ("content-type", "application/x-ndjson"),
            ("cache-control", "no-store"),
        ],
        body,
    )
        .into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tablet_http::StrictEventEnvelope;
    use epoch_stream::StreamRecord;

    #[test]
    fn follow_frames_match_the_shared_sdk_wire_fixture() {
        let mut frame = Frame {
            read: TabletReadMetadata {
                observation_scope: "local",
                read_consistency: "linearizable",
                linearizable_read_barrier: true,
                read_barrier_term: Some(2),
                read_barrier_index: Some(17),
                read_barrier_applied_index: Some(18),
            },
            resource_generation: 5,
            tablet_epoch: 3,
            shard_index: 1,
            next_offset: 7,
            record: None,
        };
        let heartbeat = serde_json::to_string(&frame).unwrap();
        let envelope: StrictEventEnvelope = serde_json::from_value(serde_json::json!({
            "id":"order-9","key":"customer","source":"test","type":"order.created",
            "payload":{"order":9},"time_ms":"999"
        }))
        .unwrap();
        frame.next_offset = 10;
        frame.record = Some(StreamTabletRecordResponse::with_partition(
            StreamRecord {
                partition: 0,
                offset: 9,
                appended_at_ms: 1000,
                envelope: envelope.into(),
            },
            1,
        ));
        let record = serde_json::to_string(&frame).unwrap();
        assert_eq!(
            format!("{heartbeat}\n{record}\n"),
            include_str!("../../../../tests/fixtures/stream-follow.ndjson")
        );
    }
}
