use dashmap::DashMap;
use std::collections::BTreeSet;

pub type ConnId = u64;
pub type SubId = String;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Binding {
    pub conn_id: ConnId,
    pub sub_id: SubId,
    pub key: Option<String>,
}

/// Aggregate interest for one stream. `all_keys` is true when a
/// keyless subscription exists or the exact-key set crossed the
/// caller's bound and must fail open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RegistryInterest {
    pub(crate) all_keys: bool,
    pub(crate) keys: Vec<String>,
}

#[derive(Default)]
pub struct Registry {
    streams: DashMap<String, Vec<Binding>>,
}

impl Registry {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn subscribe_if<T, E>(
        &self,
        stream: &str,
        binding: Binding,
        register: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        // The entry holds the stream's lock but adds nothing until the push.
        let entry = self.streams.entry(stream.to_owned());
        let registered = register()?;
        entry.or_default().push(binding);
        Ok(registered)
    }

    pub(crate) fn unsubscribe_if(
        &self,
        stream: &str,
        conn_id: ConnId,
        sub_id: &str,
        remove: impl FnOnce() -> bool,
    ) -> bool {
        let mut bindings = self.streams.get_mut(stream);
        if !remove() {
            return false;
        }
        if let Some(bindings) = &mut bindings {
            bindings.retain(|b| !(b.conn_id == conn_id && b.sub_id == sub_id));
        }
        true
    }

    pub fn matches(&self, stream: &str, event_key: Option<&str>) -> Vec<(ConnId, SubId)> {
        self.map_matches(stream, event_key, |b| (b.conn_id, b.sub_id.clone()))
    }

    // Keep the matched bindings stable while the callback captures senders.
    // Registration and removal take this lock. A resize leaves the binding
    // in place and can replace its sender while holding the sender map guard.
    pub(crate) fn map_matches<T>(
        &self,
        stream: &str,
        event_key: Option<&str>,
        map: impl FnMut(&Binding) -> T,
    ) -> Vec<T> {
        let Some(bindings) = self.streams.get(stream) else {
            return Vec::new();
        };
        bindings
            .iter()
            .filter(|b| b.key.is_none() || b.key.as_deref() == event_key)
            .map(map)
            .collect()
    }

    pub fn binding_count(&self, stream: &str) -> usize {
        self.streams.get(stream).map(|e| e.len()).unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn can_lock_stream_for_write(&self, stream: &str) -> bool {
        self.streams.try_entry(stream.to_owned()).is_some()
    }

    /// Summarize local interest without exposing connection or
    /// subscription identities. Exact keys are sorted and deduplicated.
    /// Crossing the key count or byte budget collapses to `all_keys`.
    pub(crate) fn interest(
        &self,
        stream: &str,
        max_keys: usize,
        mut key_bytes: usize,
    ) -> Option<RegistryInterest> {
        let bindings = self.streams.get(stream)?;
        if bindings.is_empty() {
            return None;
        }
        if bindings.iter().any(|binding| binding.key.is_none()) {
            return Some(RegistryInterest {
                all_keys: true,
                keys: Vec::new(),
            });
        }

        let mut keys = BTreeSet::new();
        for key in bindings.iter().filter_map(|binding| binding.key.as_ref()) {
            if !keys.insert(key.as_str()) {
                continue;
            }
            let Some(remaining) = key_bytes.checked_sub(key.len()) else {
                return Some(RegistryInterest {
                    all_keys: true,
                    keys: Vec::new(),
                });
            };
            key_bytes = remaining;
            if keys.len() > max_keys {
                return Some(RegistryInterest {
                    all_keys: true,
                    keys: Vec::new(),
                });
            }
        }
        Some(RegistryInterest {
            all_keys: false,
            keys: keys.into_iter().map(str::to_owned).collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    fn add_binding(
        registry: &Registry,
        stream: &str,
        conn_id: ConnId,
        sub_id: &str,
        key: Option<&str>,
    ) {
        registry
            .subscribe_if(
                stream,
                Binding {
                    conn_id,
                    sub_id: sub_id.into(),
                    key: key.map(str::to_owned),
                },
                || Ok::<_, ()>(()),
            )
            .unwrap();
    }

    #[test]
    fn subscribe_then_match_returns_binding() {
        let r = Registry::new();
        add_binding(&r, "chat_messages", 1, "s1", None);
        let m = r.matches("chat_messages", None);
        assert_eq!(m, vec![(1u64, "s1".to_string())]);
    }

    #[test]
    fn refused_subscribe_leaves_no_stream_entry() {
        let r = Registry::new();
        let binding = Binding {
            conn_id: 1,
            sub_id: "s1".into(),
            key: None,
        };
        assert_eq!(
            r.subscribe_if("chat_messages", binding, || Err::<(), _>("refused")),
            Err("refused")
        );
        assert!(r.streams.is_empty());
    }

    #[test]
    fn match_on_empty_stream_returns_empty() {
        let r = Registry::new();
        assert_eq!(r.matches("chat_messages", None), Vec::new());
    }

    #[test]
    fn multiple_subs_same_stream_all_match() {
        let r = Registry::new();
        add_binding(&r, "chat_messages", 1, "s1", None);
        add_binding(&r, "chat_messages", 2, "s2", None);
        let m = r.matches("chat_messages", None);
        assert_eq!(m.len(), 2);
        assert!(m.contains(&(1u64, "s1".to_string())));
        assert!(m.contains(&(2u64, "s2".to_string())));
    }

    #[test]
    fn keyless_sub_matches_keyed_event() {
        let r = Registry::new();
        add_binding(&r, "chat_messages", 1, "s1", None);
        let m = r.matches("chat_messages", Some("room-42"));
        assert_eq!(m, vec![(1u64, "s1".to_string())]);
    }

    #[test]
    fn keyed_sub_matches_same_key_event() {
        let r = Registry::new();
        add_binding(&r, "chat_messages", 1, "s1", Some("room-42"));
        let m = r.matches("chat_messages", Some("room-42"));
        assert_eq!(m, vec![(1u64, "s1".to_string())]);
    }

    #[test]
    fn keyed_sub_does_not_match_different_key() {
        let r = Registry::new();
        add_binding(&r, "chat_messages", 1, "s1", Some("room-42"));
        let m = r.matches("chat_messages", Some("room-43"));
        assert!(m.is_empty());
    }

    #[test]
    fn keyed_sub_does_not_match_keyless_event() {
        let r = Registry::new();
        add_binding(&r, "chat_messages", 1, "s1", Some("room-42"));
        let m = r.matches("chat_messages", None);
        assert!(m.is_empty());
    }

    #[test]
    fn unsubscribe_removes_binding() {
        let r = Registry::new();
        add_binding(&r, "chat_messages", 1, "s1", None);
        r.unsubscribe_if("chat_messages", 1, "s1", || true);
        assert!(r.matches("chat_messages", None).is_empty());
    }

    #[test]
    fn unsubscribe_only_removes_matching_binding() {
        let r = Registry::new();
        add_binding(&r, "chat_messages", 1, "s1", None);
        add_binding(&r, "chat_messages", 2, "s2", None);
        r.unsubscribe_if("chat_messages", 1, "s1", || true);
        let m = r.matches("chat_messages", None);
        assert_eq!(m, vec![(2u64, "s2".to_string())]);
    }

    #[test]
    fn unsubscribe_unknown_is_noop() {
        let r = Registry::new();
        r.unsubscribe_if("chat_messages", 1, "s1", || true);
        assert!(r.matches("chat_messages", None).is_empty());
    }

    #[test]
    fn concurrent_subscribe_does_not_deadlock_and_records_all() {
        let r = Arc::new(Registry::new());
        let threads: Vec<_> = (0..16)
            .map(|i| {
                let r = Arc::clone(&r);
                thread::spawn(move || {
                    for j in 0..32 {
                        add_binding(&r, "chat_messages", i as u64, &format!("s{j}"), None);
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(r.binding_count("chat_messages"), 16 * 32);
    }

    #[test]
    fn interest_is_sorted_deduplicated_and_key_specific() {
        let r = Registry::new();
        add_binding(&r, "chat_messages", 1, "s1", Some("room-b"));
        add_binding(&r, "chat_messages", 2, "s2", Some("room-a"));
        add_binding(&r, "chat_messages", 3, "s3", Some("room-b"));
        assert_eq!(
            r.interest("chat_messages", 10, usize::MAX),
            Some(RegistryInterest {
                all_keys: false,
                keys: vec!["room-a".into(), "room-b".into()],
            })
        );
    }

    #[test]
    fn keyless_or_over_bound_interest_fails_open_to_all_keys() {
        let r = Registry::new();
        add_binding(&r, "keyless", 1, "s1", None);
        assert_eq!(
            r.interest("keyless", 1, usize::MAX),
            Some(RegistryInterest {
                all_keys: true,
                keys: vec![],
            })
        );

        add_binding(&r, "many", 1, "s1", Some("a"));
        add_binding(&r, "many", 2, "s2", Some("b"));
        assert!(r.interest("many", 1, usize::MAX).unwrap().all_keys);
        assert!(r.interest("missing", 1, usize::MAX).is_none());
    }
}
