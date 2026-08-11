// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Exhaustive execution of effects emitted by `celld-logic`.

use super::*;

impl Actor {
    pub(super) fn execute(
        &mut self,
        effect: Effect,
        immediate: &mut VecDeque<Event>,
        in_flight: &mut FuturesUnordered<EffectFuture>,
    ) {
        match effect {
            Effect::ScheduleTimer { timer, at_mono_ms } => {
                self.schedule_timer(timer, at_mono_ms);
            }
            Effect::ReadSelfNodeLease { op } => {
                let ownership = self.ownership.clone();
                let node = self.state.node().to_string();
                let started_at = self.started_at;
                in_flight.push(Box::pin(async move {
                    let result = ownership.read_self_node_lease(&node).await;
                    CompletedEffect::plain(Event::SelfNodeLeaseRead {
                        op,
                        now_ms: now_ms(),
                        now_mono_ms: started_at.elapsed().as_millis() as u64,
                        result,
                    })
                }));
            }
            Effect::CasNodeLease { op, guard, record } => {
                let ownership = self.ownership.clone();
                let started_at = self.started_at;
                in_flight.push(Box::pin(async move {
                    let result = ownership.cas_node_lease(guard, record).await;
                    CompletedEffect::plain(Event::NodeLeaseCasCompleted {
                        op,
                        now_mono_ms: started_at.elapsed().as_millis() as u64,
                        result,
                    })
                }));
            }
            Effect::ObserveNodeLeaseShadowRelease { sequence } => {
                tracing::info!(
                    event = "node_lease_shadow_release",
                    node = %self.state.node(),
                    sequence,
                    "lazy lease shadow mode would stop renewal"
                );
            }
            Effect::ObserveNodeLeaseReleased => {
                tracing::info!(
                    event = "node_lease_released",
                    node = %self.state.node(),
                    "no locally dependent cells; stopping node lease renewal"
                );
            }
            Effect::ReadOwner { op, cell } => {
                self.route_effect_started(&cell);
                let ownership = self.ownership.clone();
                let timing_cell = cell.clone();
                in_flight.push(Box::pin(async move {
                    let started = Instant::now();
                    let result = ownership.read_owner(&cell).await;
                    CompletedEffect::timed(
                        Event::OwnerRead {
                            op,
                            now_ms: now_ms(),
                            result,
                        },
                        timing_cell,
                        RouteStage::OwnershipRead,
                        started,
                    )
                }));
            }
            Effect::ReadNodeLease { op, cell, owner } => {
                self.route_effect_started(&cell);
                let ownership = self.ownership.clone();
                let timing_cell = cell;
                in_flight.push(Box::pin(async move {
                    let started = Instant::now();
                    let result = ownership.read_node_lease(&owner).await;
                    CompletedEffect::timed(
                        Event::NodeLeaseRead {
                            op,
                            now_ms: now_ms(),
                            result,
                        },
                        timing_cell,
                        RouteStage::NodeLeaseLookup,
                        started,
                    )
                }));
            }
            Effect::ReadCapacityPeers { op, cell } => {
                self.route_effect_started(&cell);
                let ownership = self.ownership.clone();
                in_flight.push(Box::pin(async move {
                    let result = ownership.read_capacity_peers().await;
                    CompletedEffect::plain(Event::CapacityPeersRead {
                        op,
                        now_ms: now_ms(),
                        result,
                    })
                }));
            }
            Effect::CasOwner {
                op,
                cell,
                guard,
                epoch,
                takeover,
            } => {
                self.route_effect_started(&cell);
                if let Some(timing) = self.route_timings.get_mut(&cell) {
                    timing
                        .fresh
                        .get_or_insert(!takeover && matches!(guard, CasGuard::Absent));
                }
                let ownership = self.ownership.clone();
                let timing_cell = cell.clone();
                in_flight.push(Box::pin(async move {
                    let started = Instant::now();
                    let result = ownership.cas_owner(&cell, guard, epoch).await;
                    CompletedEffect::timed(
                        Event::OwnerCasCompleted { op, result },
                        timing_cell,
                        RouteStage::OwnershipAcquire,
                        started,
                    )
                }));
            }
            Effect::ReconcileWakeEntry {
                cell,
                next_alarm_ms,
            } => {
                if let Some(runtime) = self.runtime.clone() {
                    // An ARMED alarm must always be reconcilable, tracked or
                    // not: belief can be lost while the alarm stands (a
                    // failed arm-time PUT, an entry retired under a racing
                    // arm), and skipping here would mean it is never
                    // re-asserted — entryless until the alarm fires or the
                    // cell moves. Gating the CONSUME side on tracking is
                    // what keeps alarm-less cells op-quiescent: untracked
                    // with no alarm, there is nothing to delete.
                    if next_alarm_ms >= 0 || runtime.wake_entry_tracked(&cell) {
                        let epoch = runtime.published_epoch(&cell).unwrap_or(1);
                        tokio::spawn(async move {
                            // Only a consumed alarm needs the replication
                            // gate; an armed one is just re-stating its entry.
                            // Removing the hint while the commit that consumed
                            // the alarm is still local would lose both the
                            // alarm and the record that could revive it.
                            let consume_durable =
                                next_alarm_ms >= 0 || !runtime.sync_refused(&cell, epoch).await;
                            runtime
                                .reconcile_wake_entry(&cell, next_alarm_ms, consume_durable)
                                .await;
                        });
                    }
                }
            }
            Effect::ReleaseOwner { op, cell, epoch } => {
                let ownership = self.ownership.clone();
                in_flight.push(Box::pin(async move {
                    let result = ownership.release_owner(&cell, epoch).await;
                    CompletedEffect::plain(Event::OwnerReleased { op, result })
                }));
            }
            Effect::Restore { op, cell, spec } => {
                self.route_effect_started(&cell);
                if let Some(runtime) = self.runtime.clone() {
                    let timing_cell = cell.clone();
                    in_flight.push(Box::pin(async move {
                        let started = Instant::now();
                        let result = runtime.restore_cell(&cell, &spec).await.map_err(|error| {
                            eprintln!("celld restore failed for {cell}: {error:#}");
                            Failure::Definite
                        });
                        CompletedEffect::timed(
                            Event::RestoreCompleted { op, result },
                            timing_cell,
                            RouteStage::Restore,
                            started,
                        )
                    }));
                } else {
                    self.record_effect_timing(EffectTiming {
                        cell,
                        stage: RouteStage::Restore,
                        elapsed_us: 0,
                    });
                    immediate.push_back(Event::RestoreCompleted {
                        op,
                        result: Ok(celld_logic::RestoreOutcome {
                            restored: false,
                            alarm: None,
                        }),
                    });
                }
            }
            Effect::StartRuntime { op, cell, epoch } => {
                self.route_effect_started(&cell);
                if let Some(runtime) = self.runtime.clone() {
                    let fresh = self
                        .route_timings
                        .get(&cell)
                        .and_then(|timing| timing.fresh)
                        .unwrap_or(false);
                    let timing_cell = cell.clone();
                    in_flight.push(Box::pin(async move {
                        let started = Instant::now();
                        let result = runtime
                            .start_cell(cell.clone(), epoch, fresh)
                            .await
                            .map_err(|error| {
                                eprintln!("celld runtime start failed for {cell}: {error:#}");
                                Failure::Definite
                            });
                        CompletedEffect::timed(
                            Event::RuntimeStarted { op, result },
                            timing_cell,
                            RouteStage::IsolateStartup,
                            started,
                        )
                    }));
                } else {
                    self.record_effect_timing(EffectTiming {
                        cell,
                        stage: RouteStage::IsolateStartup,
                        elapsed_us: 0,
                    });
                    immediate.push_back(Event::RuntimeStarted { op, result: Ok(()) });
                }
            }
            Effect::Publish { op, cell, epoch } => {
                self.route_effect_started(&cell);
                let publish_started = Instant::now();
                self.publishes += 1;
                let result = if self.fail_publish_once {
                    self.fail_publish_once = false;
                    Err(Failure::Ambiguous)
                } else {
                    self.runtime
                        .as_ref()
                        .map_or(Ok(()), |runtime| runtime.publish_cell(&cell, epoch))
                        .map_err(|error| {
                            eprintln!("celld runtime publication failed for {cell}: {error:#}");
                            Failure::Definite
                        })
                };
                if result.is_ok() {
                    self.published.insert(cell.clone());
                }
                self.record_effect_timing(EffectTiming {
                    cell: cell.clone(),
                    stage: RouteStage::RegistryInsert,
                    elapsed_us: publish_started.elapsed().as_micros() as u64,
                });
                if result.is_ok() {
                    let node = self.state.node().to_string();
                    self.finish_route(&cell, "activated", "", Some((&node, epoch)));
                }
                immediate.push_back(Event::Published { op, result });
            }
            Effect::EnsureDurable { op, cell, epoch } => {
                let waiters = self.eviction_waiters.remove(&cell).unwrap_or_default();
                self.durability_waiters.insert(op, (cell.clone(), waiters));
                if let Some(runtime) = self.runtime.clone() {
                    in_flight.push(Box::pin(async move {
                        let result = runtime.ensure_durable(&cell, epoch).await.map_err(|error| {
                            eprintln!(
                                "celld durability proof failed for {cell} epoch {epoch}: {error:#}"
                            );
                            Failure::Ambiguous
                        });
                        CompletedEffect::plain(Event::DurabilityChecked { op, result })
                    }));
                } else {
                    immediate.push_back(Event::DurabilityChecked { op, result: Ok(()) });
                }
            }
            // The output gate: prove the cell durable, then let the core release
            // the held write response. Reuses the same recency-proving primitive
            // as EnsureDurable — a proof issued after the write covers it.
            Effect::AwaitDurable {
                op,
                cell,
                epoch,
                position,
            } => {
                if let Some(runtime) = self.runtime.clone() {
                    in_flight.push(Box::pin(async move {
                        // The replicator reports the position it actually proved
                        // durable; the core acks only if it covers this write.
                        let result = match runtime.await_durable(&cell, epoch, position).await {
                            Ok(durable) => Ok(durable),
                            Err(error) => {
                                eprintln!(
                                    "celld output-gate durability proof failed for {cell} \
                                     epoch {epoch}: {error:#}"
                                );
                                Err(Failure::Ambiguous)
                            }
                        };
                        CompletedEffect::plain(Event::DurableReached { op, result })
                    }));
                } else {
                    immediate.push_back(Event::DurableReached {
                        op,
                        result: Ok(position),
                    });
                }
            }
            Effect::ReleaseResponse { request, result } => {
                if self.ws_gated.contains_key(&request) {
                    self.ws_release(request, result.is_ok());
                } else if let Some(reply) = self.gated_responses.remove(&request) {
                    let _ = reply.send(result);
                }
            }
            Effect::StopRuntime {
                op,
                cell,
                epoch,
                cause,
            } => {
                self.stops += 1;
                let evicting = matches!(cause, StopCause::Evict { .. });
                // Handing the cell away makes the local snapshot dead weight;
                // keeping it is the whole point of an idle hibernation.
                let preserve_local = !matches!(cause, StopCause::Evict { rebalance: true });
                if evicting {
                    if let Some(live) = &self.live_load {
                        live.shed_cells.fetch_add(1, Ordering::Relaxed);
                    }
                }
                self.published.remove(&cell);
                if let Some(runtime) = self.runtime.clone() {
                    in_flight.push(Box::pin(async move {
                        runtime
                            .stop_cell(&cell, epoch, evicting, preserve_local)
                            .await;
                        CompletedEffect::plain(Event::RuntimeStopped { op })
                    }));
                } else {
                    immediate.push_back(Event::RuntimeStopped { op });
                }
            }
            Effect::FireAlarm {
                op,
                cell,
                scheduled_ms,
                ..
            } => {
                let started_at = self.started_at;
                if let Some(runtime) = self.runtime.clone() {
                    in_flight.push(Box::pin(async move {
                        let result =
                            runtime
                                .fire_alarm(cell, scheduled_ms)
                                .await
                                .map_err(|error| {
                                    eprintln!("celld alarm dispatch failed: {error:#}");
                                    Failure::Definite
                                });
                        CompletedEffect::plain(Event::AlarmFinished {
                            op,
                            now_ms: now_ms(),
                            now_mono_ms: started_at.elapsed().as_millis() as u64,
                            result,
                        })
                    }));
                } else {
                    immediate.push_back(Event::AlarmFinished {
                        op,
                        now_ms: now_ms(),
                        now_mono_ms: started_at.elapsed().as_millis() as u64,
                        result: Ok((None, true)),
                    });
                }
            }
            Effect::Complete { request, result } => {
                if let Some(cell) = self.request_cells.remove(&request) {
                    match &result {
                        Ok(Route::Remote { node, epoch, .. }) => {
                            self.finish_route(&cell, "remote_owner", "", Some((node, *epoch)));
                        }
                        Ok(Route::Local) => {
                            self.finish_route(&cell, "resident_after_wait", "", None);
                        }
                        Err(error) => {
                            self.finish_route(
                                &cell,
                                "route_error",
                                request_error_phase(*error),
                                None,
                            );
                        }
                    }
                }
                if let Some(reply) = self.pending.remove(&request) {
                    let local = result == Ok(Route::Local);
                    if reply
                        .send(result.map(|route| Routed { request, route }))
                        .is_err()
                        && local
                    {
                        immediate.push_back(Event::ActivityFinished { request });
                    }
                }
            }
            Effect::CompleteWorker { request, route } => {
                if let Some(op) = route.as_ref().and_then(|route| route.retired_durability) {
                    if let Some((_, waiters)) = self.durability_waiters.remove(&op) {
                        for waiter in waiters {
                            let _ = waiter.send(());
                        }
                    }
                }
                if let Some(reply) = self.pending_workers.remove(&request) {
                    let reserved = route.is_some();
                    if reply.send(WorkerRouted { request, route }).is_err() && reserved {
                        immediate.push_back(Event::ActivityFinished { request });
                    }
                }
            }
            Effect::CloseWebSocket { cell, websocket } => {
                // The core declined to hold this transport. Drop it and tell
                // the core it is gone, so the cell is not left believing it
                // has a socket the node already closed.
                eprintln!(
                    "celld refused an outbound WebSocket for {cell}: the node's \
                     outbound pin budget is spent"
                );
                celld::js::ws_unregister(websocket);
                immediate.push_back(Event::WebSocketClosed { cell, websocket });
            }
            Effect::Halt { code, reason } => {
                // Say why before going. Self-fencing is the most drastic thing
                // this process does, and an exit code on its own leaves an
                // operator to guess between a lease it could not renew, a
                // replicator that died, and a crash.
                match reason {
                    celld_logic::HaltReason::NodeLeaseExpired => tracing::warn!(
                        event = "node_lease_watchdog_fence",
                        code,
                        "SELF-FENCE: node lease not renewed within TTL — halting"
                    ),
                }
                let _ = self.fence.send(code);
            }
        }
    }
}
