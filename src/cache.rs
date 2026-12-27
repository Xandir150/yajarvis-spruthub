use crate::protocol::{Accessory, ControlValue, Group, HubInfo, Room, Scenario};
use std::collections::HashMap;
use std::time::Instant;

/// Unique key for a cached characteristic: `(accessory_id, service_id, characteristic_id)`.
pub type CharacteristicKey = (i64, i64, i64);

#[derive(Debug, Clone, PartialEq)]
pub struct CharacteristicEntry {
    pub accessory_id: i64,
    pub accessory_name: String,
    pub room_id: Option<i64>,
    pub service_id: i64,
    pub service_name: String,
    pub service_type: String,
    pub characteristic_id: i64,
    pub name: String,
    pub kind: String,
    pub value: Option<ControlValue>,
    pub read: bool,
    pub write: bool,
    pub events: bool,
}

/// Read-only point-in-time snapshot of the in-memory catalog cache.
#[derive(Debug, Clone, Default)]
pub struct CatalogSnapshot {
    pub hub: Option<HubInfo>,
    pub accessories: Vec<Accessory>,
    pub rooms: Vec<Room>,
    pub groups: Vec<Group>,
    pub scenarios: Vec<Scenario>,
    pub characteristic_count: usize,
    pub generation: u64,
}

/// In-memory cache of Sprut.hub devices, rooms, groups, scenarios, and characteristics.
#[derive(Debug, Default)]
pub struct CatalogCache {
    hub: Option<HubInfo>,
    accessories: Vec<Accessory>,
    rooms: Vec<Room>,
    groups: Vec<Group>,
    scenarios: Vec<Scenario>,
    characteristics: HashMap<CharacteristicKey, CharacteristicEntry>,
    generation: u64,
    updated_at: Option<Instant>,
}

impl CatalogCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Atomically replaces the full catalog snapshot and rebuilds the characteristic index.
    pub fn replace_catalog(
        &mut self,
        hub: Option<HubInfo>,
        accessories: Vec<Accessory>,
        rooms: Vec<Room>,
        groups: Vec<Group>,
        scenarios: Vec<Scenario>,
    ) {
        let mut characteristics = HashMap::new();
        for acc in &accessories {
            let room_id = acc.effective_room_id();
            for svc in &acc.services {
                let s_id = if svc.s_id != 0 { svc.s_id } else { 0 };
                for ch in &svc.characteristics {
                    let a_id = if ch.a_id != 0 { ch.a_id } else { acc.id };
                    let cs_id = if ch.s_id != 0 { ch.s_id } else { s_id };
                    let c_id = ch.c_id;
                    if a_id <= 0 || cs_id <= 0 || c_id <= 0 {
                        continue;
                    }
                    characteristics.insert(
                        (a_id, cs_id, c_id),
                        CharacteristicEntry {
                            accessory_id: a_id,
                            accessory_name: acc.name.clone(),
                            room_id,
                            service_id: cs_id,
                            service_name: svc.name.clone(),
                            service_type: svc.kind.clone(),
                            characteristic_id: c_id,
                            name: ch.control.name.clone(),
                            kind: ch.control.kind.clone(),
                            value: ch.control.typed_value(),
                            read: ch.control.read,
                            write: ch.control.write,
                            events: ch.control.events,
                        },
                    );
                }
            }
        }

        self.hub = hub;
        self.accessories = accessories;
        self.rooms = rooms;
        self.groups = groups;
        self.scenarios = scenarios;
        self.characteristics = characteristics;
        self.generation += 1;
        self.updated_at = Some(Instant::now());
    }

    /// Updates a single characteristic value in both the flat index and nested accessory list.
    /// Returns `true` if the characteristic existed in the cache.
    pub fn update_characteristic_value(
        &mut self,
        a_id: i64,
        s_id: i64,
        c_id: i64,
        value: ControlValue,
    ) -> bool {
        let Some(entry) = self.characteristics.get_mut(&(a_id, s_id, c_id)) else {
            return false;
        };
        entry.value = Some(value.clone());

        let json_val = value.to_json();
        if let Some(acc) = self.accessories.iter_mut().find(|a| a.id == a_id)
            && let Some(svc) = acc.services.iter_mut().find(|s| s.s_id == s_id)
            && let Some(ch) = svc.characteristics.iter_mut().find(|c| c.c_id == c_id)
        {
            ch.control.value = Some(json_val);
        }

        self.updated_at = Some(Instant::now());
        true
    }

    /// Clears all cached entities (used when switching to a different hub host or clearing config).
    pub fn clear(&mut self) {
        self.hub = None;
        self.accessories.clear();
        self.rooms.clear();
        self.groups.clear();
        self.scenarios.clear();
        self.characteristics.clear();
        self.updated_at = None;
        self.generation += 1;
    }

    pub fn is_ready(&self) -> bool {
        self.updated_at.is_some()
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn updated_at(&self) -> Option<Instant> {
        self.updated_at
    }

    pub fn hub(&self) -> Option<&HubInfo> {
        self.hub.as_ref()
    }

    pub fn accessories(&self) -> &[Accessory] {
        &self.accessories
    }

    pub fn rooms(&self) -> &[Room] {
        &self.rooms
    }

    pub fn groups(&self) -> &[Group] {
        &self.groups
    }

    pub fn scenarios(&self) -> &[Scenario] {
        &self.scenarios
    }

    pub fn characteristic(&self, key: CharacteristicKey) -> Option<&CharacteristicEntry> {
        self.characteristics.get(&key)
    }

    pub fn characteristic_count(&self) -> usize {
        self.characteristics.len()
    }

    pub fn snapshot(&self) -> CatalogSnapshot {
        CatalogSnapshot {
            hub: self.hub.clone(),
            accessories: self.accessories.clone(),
            rooms: self.rooms.clone(),
            groups: self.groups.clone(),
            scenarios: self.scenarios.clone(),
            characteristic_count: self.characteristics.len(),
            generation: self.generation,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{Characteristic, CharacteristicControl, Service};
    use serde_json::json;

    #[test]
    fn replace_update_and_clear_catalog() {
        let mut cache = CatalogCache::new();
        assert!(!cache.is_ready());

        let acc = Accessory {
            id: 10,
            name: "Люстра".into(),
            online: Some(true),
            room_id: Some(1),
            services: vec![Service {
                a_id: 10,
                s_id: 2,
                name: "Свет".into(),
                kind: "Lightbulb".into(),
                characteristics: vec![Characteristic {
                    a_id: 10,
                    s_id: 2,
                    c_id: 3,
                    control: CharacteristicControl {
                        name: "On".into(),
                        kind: "On".into(),
                        value: Some(json!({ "boolValue": false })),
                        read: true,
                        write: true,
                        ..Default::default()
                    },
                }],
                ..Default::default()
            }],
            ..Default::default()
        };

        cache.replace_catalog(
            Some(HubInfo {
                serial: "SH-1".into(),
                name: "Home".into(),
                online: true,
                ..Default::default()
            }),
            vec![acc],
            vec![Room {
                id: 1,
                name: "Гостиная".into(),
                ..Default::default()
            }],
            vec![Group {
                id: 5,
                name: "Весь свет".into(),
                room_id: Some(1),
                accessory_ids: vec![10],
                ..Default::default()
            }],
            vec![Scenario {
                index: "s1".into(),
                name: "Кино".into(),
                kind: "BLOCK".into(),
                active: true,
                ..Default::default()
            }],
        );

        assert!(cache.is_ready());
        assert_eq!(cache.generation(), 1);
        assert_eq!(cache.characteristic_count(), 1);
        assert_eq!(
            cache.characteristic((10, 2, 3)).unwrap().value,
            Some(ControlValue::Bool(false))
        );

        assert!(cache.update_characteristic_value(10, 2, 3, ControlValue::Bool(true)));
        assert_eq!(
            cache.characteristic((10, 2, 3)).unwrap().value,
            Some(ControlValue::Bool(true))
        );
        assert_eq!(
            cache.accessories()[0].services[0].characteristics[0]
                .control
                .typed_value(),
            Some(ControlValue::Bool(true))
        );
        assert!(!cache.update_characteristic_value(99, 99, 99, ControlValue::Bool(true)));

        cache.clear();
        assert!(!cache.is_ready());
        assert_eq!(cache.characteristic_count(), 0);
        assert!(cache.accessories().is_empty());
        assert!(cache.rooms().is_empty());
        assert!(cache.groups().is_empty());
        assert!(cache.scenarios().is_empty());
        assert_eq!(cache.generation(), 2);
    }
}
