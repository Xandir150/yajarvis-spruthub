use crate::cache::CatalogSnapshot;
use crate::client::{ConnectionState, SprutClient};
use crate::config::DecorativeLights;
use crate::protocol::{
    Accessory, Characteristic, ControlValue, Group, Room, Scenario, Service, SprutError,
};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::time::Duration;

/// Returns YaJarvis tool definitions in flat format (no nested `"function"` key).
pub fn tool_definitions() -> Vec<Value> {
    vec![
        json!({
            "type": "function",
            "name": "spruthub_search_devices",
            "description": "Поиск устройств, датчиков, комнат, групп и сценариев в кеше Sprut.hub. Показывает текущие значения датчиков и доступные для записи характеристики.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Название устройства, датчика, услуги или разговорный алиас (например: люстра, температура, свет)."
                    },
                    "room": {
                        "type": "string",
                        "description": "Название комнаты или разговорная форма (например: гостиная, в спальне, кухня)."
                    },
                    "category": {
                        "type": "string",
                        "enum": ["all", "light", "socket", "sensor", "climate", "cover", "lock", "fan", "switch"],
                        "description": "Фильтр по категории устройств."
                    },
                    "include_sensors": {
                        "type": "boolean",
                        "description": "Включать ли значения характеристик/датчиков в ответ (по умолчанию true)."
                    },
                    "include_scenarios": {
                        "type": "boolean",
                        "description": "Включать ли список сценариев (по умолчанию false)."
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Максимум устройств в ответе (1..100, по умолчанию 25)."
                    }
                }
            }
        }),
        json!({
            "type": "function",
            "name": "spruthub_get_device",
            "description": "Прочитать текущее состояние, датчики и характеристики конкретного устройства Sprut.hub по ID или имени.",
            "parameters": {
                "type": "object",
                "properties": {
                    "device_id": {
                        "type": "integer",
                        "description": "Числовой ID устройства (accessory id)."
                    },
                    "name": {
                        "type": "string",
                        "description": "Название устройства или разговорный алиас."
                    },
                    "room": {
                        "type": "string",
                        "description": "Комната для уточнения при одинаковых названиях."
                    }
                }
            }
        }),
        json!({
            "type": "function",
            "name": "spruthub_set_characteristic",
            "description": "Изменить доступную для записи характеристику одного устройства Sprut.hub (например, включить свет, задать яркость или температуру). Для устройств с несколькими сервисами можно указать service_id или service (например, «Луна», «Фон»); без них автоматически выбирается основной Lightbulb. Для ColorTemperature поддерживаются миреды, кельвины (например 3000, \"3000K\", \"4000 К\") и пресеты: тёплый, нейтральный/дневной, холодный.",
            "parameters": {
                "type": "object",
                "properties": {
                    "device_id": {
                        "type": "integer",
                        "description": "Числовой ID устройства (предпочтительно при неоднозначности)."
                    },
                    "name": {
                        "type": "string",
                        "description": "Название устройства или разговорный алиас."
                    },
                    "room": {
                        "type": "string",
                        "description": "Комната для уточнения устройства."
                    },
                    "service_id": {
                        "type": "integer",
                        "description": "Числовой ID сервиса (sId) для явного выбора при нескольких одинаковых характеристиках."
                    },
                    "service": {
                        "type": "string",
                        "description": "Имя сервиса для явного выбора при нескольких одинаковых характеристиках (например: «Луна», «Фон»)."
                    },
                    "characteristic": {
                        "type": "string",
                        "description": "Имя/тип характеристики или алиас (например: On, свет, питание, Brightness, яркость, ColorTemperature, температура цвета, TargetTemperature, температура)."
                    },
                    "value": {
                        "description": "Новое значение: bool, число, строка или разговорный алиас (вкл/выкл). Для ColorTemperature также кельвины (3000, \"3000K\", \"4000 К\") и пресеты (тёплый, нейтральный, дневной, холодный)."
                    }
                },
                "required": ["characteristic", "value"]
            }
        }),
        json!({
            "type": "function",
            "name": "spruthub_control_group",
            "description": "Пакетно управлять всеми подходящими устройствами в комнате или группе одним вызовом. Для category=\"light\" по умолчанию (include_decorative: false) включается/выключается только основной свет; передавайте include_decorative: true только когда пользователь просит «весь свет» / «всё освещение». Для конкретной ленты или гирлянды управляйте устройством по имени через spruthub_set_characteristic.",
            "parameters": {
                "type": "object",
                "properties": {
                    "room": {
                        "type": "string",
                        "description": "Комната (например: гостиная, спальня, кухня)."
                    },
                    "group": {
                        "type": "string",
                        "description": "Название группы в Sprut.hub."
                    },
                    "category": {
                        "type": "string",
                        "enum": ["all", "light", "socket", "climate", "cover", "lock", "fan", "switch"],
                        "description": "Категория устройств в комнате/группе (например: light для света)."
                    },
                    "include_decorative": {
                        "type": "boolean",
                        "description": "Только для category=\"light\". false (по умолчанию) — управлять только основным светом (без декоративного). true — включить также декоративный свет (ленты, гирлянды, подсветки); передавайте true только когда пользователь просит «весь свет» / «всё освещение»."
                    },
                    "characteristic": {
                        "type": "string",
                        "description": "Характеристика для изменения (по умолчанию On)."
                    },
                    "value": {
                        "description": "Новое значение для всех подходящих устройств (bool, число, строка или вкл/выкл)."
                    }
                },
                "required": ["value"]
            }
        }),
        json!({
            "type": "function",
            "name": "spruthub_run_scenario",
            "description": "Запустить сценарий Sprut.hub по index или названию.",
            "parameters": {
                "type": "object",
                "properties": {
                    "index": {
                        "type": "string",
                        "description": "Индекс сценария из каталога Sprut.hub."
                    },
                    "name": {
                        "type": "string",
                        "description": "Название сценария или разговорный запрос."
                    }
                }
            }
        }),
    ]
}

/// Dispatches a YaJarvis `"tool"` request to the corresponding Sprut.hub handler.
pub async fn handle_tool_call(
    client: &SprutClient,
    name: &str,
    raw_args: &Value,
) -> Result<Value, String> {
    let args = parse_args(raw_args)?;
    match name {
        "spruthub_search_devices" => handle_search_devices(client, &args),
        "spruthub_get_device" => handle_get_device(client, &args),
        "spruthub_set_characteristic" => handle_set_characteristic(client, &args).await,
        "spruthub_control_group" => handle_control_group(client, &args).await,
        "spruthub_run_scenario" => handle_run_scenario(client, &args).await,
        _ => Err(format!("Неизвестный инструмент: {name}")),
    }
}

const BATCH_BUDGET: Duration = Duration::from_secs(10);
const BATCH_PER_CALL_TIMEOUT: Duration = Duration::from_secs(4);

fn parse_args(raw: &Value) -> Result<Value, String> {
    match raw {
        Value::Object(_) => Ok(raw.clone()),
        Value::Null => Ok(json!({})),
        Value::String(s) if s.trim().is_empty() => Ok(json!({})),
        Value::String(s) => serde_json::from_str::<Value>(s)
            .ok()
            .filter(Value::is_object)
            .ok_or_else(|| "Некорректный формат arguments: ожидается JSON-объект.".into()),
        _ => Err("Некорректный формат arguments: ожидается JSON-объект.".into()),
    }
}

fn read_snapshot(client: &SprutClient) -> Result<(CatalogSnapshot, ConnectionState), String> {
    let state = client.state();
    if state == ConnectionState::Unconfigured {
        return Err("Sprut.hub не настроен: укажите host и token в настройках плагина.".into());
    }
    let cache = client.cache();
    let guard = cache
        .read()
        .map_err(|_| "Внутренняя ошибка доступа к кешу каталога.".to_owned())?;
    if !guard.is_ready() {
        return Err(
            "Sprut.hub недоступен: нет подключения к хабу или каталог ещё не загружен.".into(),
        );
    }
    Ok((guard.snapshot(), state))
}

fn ensure_connected(client: &SprutClient) -> Result<CatalogSnapshot, String> {
    let (snap, state) = read_snapshot(client)?;
    if state != ConnectionState::Connected {
        return Err("Sprut.hub недоступен: нет активного WebSocket-подключения.".into());
    }
    Ok(snap)
}

fn map_sprut_error(err: SprutError) -> String {
    match err {
        SprutError::NotConfigured => {
            "Sprut.hub не настроен: укажите host и token в настройках плагина.".into()
        }
        SprutError::NotConnected => {
            "Sprut.hub недоступен: нет активного WebSocket-подключения.".into()
        }
        SprutError::QueueTimeout => {
            "Таймаут очереди отправки Sprut.hub: команда не отправлена.".into()
        }
        SprutError::Timeout => "Таймаут ожидания ответа от Sprut.hub.".into(),
        SprutError::Cancelled => "Операция отменена из-за смены настроек или остановки.".into(),
        SprutError::AuthFailed(_) => {
            "Ошибка авторизации в Sprut.hub: проверьте токен в настройках.".into()
        }
        SprutError::Rpc { code, .. } => format!("Sprut.hub вернул ошибку RPC (код {code})."),
        SprutError::InvalidConfig(msg) => format!("Некорректная конфигурация Sprut.hub: {msg}"),
        SprutError::Transport(_) => "Ошибка соединения с Sprut.hub.".into(),
        SprutError::Protocol(_) => "Ошибка протокола Sprut.hub.".into(),
    }
}

fn handle_search_devices(client: &SprutClient, args: &Value) -> Result<Value, String> {
    let (snap, state) = read_snapshot(client)?;
    let query = args
        .get("query")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let room_filter = args
        .get("room")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let category = match args
        .get("category")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => normalize_category(raw).ok_or_else(|| {
            format!(
                "Неизвестная категория «{raw}». Допустимые: all, light, socket, switch, cover, lock, fan, climate, sensor."
            )
        })?,
        None => "all",
    };
    let include_sensors = args
        .get("include_sensors")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let include_scenarios = args
        .get("include_scenarios")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let limit = args
        .get("limit")
        .and_then(Value::as_u64)
        .map(|n| n.clamp(1, 100) as usize)
        .unwrap_or(25);

    let room_ids: Option<Vec<i64>> = if let Some(room_q) = room_filter {
        let matched = match_rooms(&snap.rooms, room_q);
        if matched.is_empty() {
            return Ok(json!({
                "ok": true,
                "hub_connected": state == ConnectionState::Connected,
                "devices": [],
                "message": format!("Комната «{room_q}» не найдена.")
            }));
        }
        if matched.len() > 1 {
            return Ok(ambiguity_response(
                format!("Найдено несколько комнат для «{room_q}». Уточните название."),
                matched
                    .iter()
                    .map(|r| json!({ "room_id": r.id, "name": r.name }))
                    .collect(),
            ));
        }
        Some(vec![matched[0].id])
    } else {
        None
    };

    let mut devices = Vec::new();
    for acc in &snap.accessories {
        if let Some(ref ids) = room_ids
            && !acc.effective_room_id().is_some_and(|id| ids.contains(&id))
        {
            continue;
        }
        if category != "all" && !accessory_matches_category(acc, category) {
            continue;
        }
        if let Some(q) = query
            && !accessory_matches_query(acc, q, &snap.rooms)
        {
            continue;
        }
        devices.push(format_accessory(acc, &snap.rooms, include_sensors));
        if devices.len() >= limit {
            break;
        }
    }

    let mut result = json!({
        "ok": true,
        "hub_connected": state == ConnectionState::Connected,
        "count": devices.len(),
        "devices": devices,
    });
    if state != ConnectionState::Connected {
        result["stale"] = json!(true);
        result["warning"] = json!("Хаб сейчас недоступен, показаны данные из кеша.");
    }
    if include_scenarios {
        let scenarios: Vec<Value> = snap
            .scenarios
            .iter()
            .filter(|s| {
                query
                    .map(|q| text_matches_query(&s.name, q) || text_matches_query(&s.desc, q))
                    .unwrap_or(true)
            })
            .map(|s| {
                json!({
                    "index": s.index,
                    "name": s.name,
                    "active": s.active,
                })
            })
            .collect();
        result["scenarios"] = json!(scenarios);
    }

    Ok(result)
}

fn handle_get_device(client: &SprutClient, args: &Value) -> Result<Value, String> {
    let (snap, state) = read_snapshot(client)?;
    let device = match resolve_accessory(&snap, args) {
        ResolveOutcome::Found(acc) => acc,
        ResolveOutcome::Ambiguous(resp) => return Ok(resp),
        ResolveOutcome::NotFound(msg) => {
            return Ok(json!({ "ok": false, "found": false, "message": msg }));
        }
    };

    let mut result = json!({
        "ok": true,
        "hub_connected": state == ConnectionState::Connected,
        "device": format_accessory(device, &snap.rooms, true),
    });
    if state != ConnectionState::Connected {
        result["stale"] = json!(true);
        result["warning"] = json!("Хаб сейчас недоступен, показаны данные из кеша.");
    }
    Ok(result)
}

async fn handle_set_characteristic(client: &SprutClient, args: &Value) -> Result<Value, String> {
    let snap = ensure_connected(client)?;
    let char_query = args
        .get("characteristic")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Не указан параметр characteristic.".to_owned())?;
    let raw_value = args
        .get("value")
        .ok_or_else(|| "Не указан параметр value.".to_owned())?;

    let acc = match resolve_accessory(&snap, args) {
        ResolveOutcome::Found(a) => a,
        ResolveOutcome::Ambiguous(resp) => return Ok(resp),
        ResolveOutcome::NotFound(msg) => {
            return Ok(json!({ "ok": false, "found": false, "message": msg }));
        }
    };

    if acc.online == Some(false) {
        return Ok(json!({
            "ok": false,
            "offline": true,
            "skipped_offline": 1,
            "device_id": acc.id,
            "name": acc.name,
            "room": room_name_for(&snap.rooms, acc.effective_room_id()),
            "message": format!("Устройство «{}» недоступно (offline); команда не отправлена.", acc.name)
        }));
    }

    let service_id =
        match args.get("service_id") {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.as_i64().ok_or_else(|| {
                "Некорректный формат service_id: ожидается целое число.".to_owned()
            })?),
        };
    let service_name = args
        .get("service")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let decorative = client.decorative_lights();
    let target = match select_writable_characteristic(
        acc,
        char_query,
        service_id,
        service_name,
        &decorative,
    ) {
        CharSelectOutcome::Selected(ch) => ch,
        CharSelectOutcome::EarlyReturn(resp) => return Ok(resp),
    };
    let a_id = if target.a_id != 0 {
        target.a_id
    } else {
        acc.id
    };
    let s_id = target.s_id;
    let c_id = target.c_id;
    let control_value = coerce_control_value(raw_value, target)?;

    client
        .call(
            "characteristic",
            "update",
            json!({
                "aId": a_id,
                "sId": s_id,
                "cId": c_id,
                "control": {
                    "value": control_value.to_json()
                }
            }),
            None,
        )
        .await
        .map_err(map_sprut_error)?;

    if let Ok(mut guard) = client.cache().write() {
        guard.update_characteristic_value(a_id, s_id, c_id, control_value.clone());
    }

    Ok(json!({
        "ok": true,
        "device_id": acc.id,
        "name": acc.name,
        "room": room_name_for(&snap.rooms, acc.effective_room_id()),
        "characteristic": effective_char_name(target),
        "value": control_value_display(&control_value),
        "message": format!("Устройство «{}»: {} = {}.", acc.name, effective_char_name(target), control_value_label(&control_value))
    }))
}

async fn handle_control_group(client: &SprutClient, args: &Value) -> Result<Value, String> {
    let snap = ensure_connected(client)?;
    let room_q = args
        .get("room")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let group_q = args
        .get("group")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if room_q.is_none() && group_q.is_none() {
        return Err("Укажите комнату (room) или группу (group) для пакетной команды.".into());
    }

    let raw_value = args
        .get("value")
        .ok_or_else(|| "Не указан параметр value.".to_owned())?;
    let char_query = args
        .get("characteristic")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("On");
    let category = match args
        .get("category")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => normalize_category(raw).ok_or_else(|| {
            format!(
                "Неизвестная категория «{raw}». Допустимые: all, light, socket, switch, cover, lock, fan, climate, sensor."
            )
        })?,
        None => "all",
    };

    let mut target_room: Option<&Room> = None;
    if let Some(rq) = room_q {
        let matched = match_rooms(&snap.rooms, rq);
        if matched.is_empty() {
            return Ok(json!({
                "ok": false,
                "found": false,
                "message": format!("Комната «{rq}» не найдена.")
            }));
        }
        if matched.len() > 1 {
            return Ok(ambiguity_response(
                format!("Найдено несколько комнат для «{rq}». Уточните название."),
                matched
                    .iter()
                    .map(|r| json!({ "room_id": r.id, "name": r.name }))
                    .collect(),
            ));
        }
        target_room = Some(matched[0]);
    }

    let mut target_group: Option<&Group> = None;
    if let Some(gq) = group_q {
        let matched = match_groups(&snap.groups, gq, target_room.map(|r| r.id));
        if matched.is_empty() {
            return Ok(json!({
                "ok": false,
                "found": false,
                "message": format!("Группа «{gq}» не найдена.")
            }));
        }
        if matched.len() > 1 {
            return Ok(ambiguity_response(
                format!("Найдено несколько групп для «{gq}». Уточните название."),
                matched
                    .iter()
                    .map(|g| {
                        json!({
                            "group_id": g.id,
                            "name": g.name,
                            "room": room_name_for(&snap.rooms, g.room_id),
                        })
                    })
                    .collect(),
            ));
        }
        target_group = Some(matched[0]);
    }

    let include_decorative = args
        .get("include_decorative")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let decorative = client.decorative_lights();

    let group_acc_ids: Option<HashSet<i64>> =
        target_group.map(|g| g.accessory_ids.iter().copied().collect());
    let group_svc_ids: Option<HashSet<i64>> =
        target_group.map(|g| g.service_ids.iter().copied().collect());

    let mut targets: Vec<(&Accessory, &Characteristic, ControlValue)> = Vec::new();
    let mut results = Vec::new();
    let mut rejected = 0usize;
    let mut skipped_offline = 0usize;
    for acc in &snap.accessories {
        if let Some(room) = target_room
            && acc.effective_room_id() != Some(room.id)
        {
            continue;
        }
        if let Some(ref acc_ids) = group_acc_ids {
            let in_group_acc = acc_ids.contains(&acc.id);
            let in_group_svc = group_svc_ids
                .as_ref()
                .is_some_and(|sids| acc.services.iter().any(|s| sids.contains(&s.s_id)));
            if !in_group_acc && !in_group_svc {
                continue;
            }
        }
        for svc in &acc.services {
            if let Some(ref sids) = group_svc_ids
                && !sids.is_empty()
                && !sids.contains(&svc.s_id)
                && !group_acc_ids
                    .as_ref()
                    .is_some_and(|aids| aids.contains(&acc.id))
            {
                continue;
            }
            if category != "all" && !service_matches_category(svc, category) {
                continue;
            }
            if category == "light"
                && !include_decorative
                && is_decorative_light(acc, svc, &decorative)
            {
                continue;
            }
            for ch in &svc.characteristics {
                if !ch.control.write || !characteristic_matches_query(ch, char_query) {
                    continue;
                }
                if acc.online == Some(false) {
                    skipped_offline += 1;
                    results.push(json!({
                        "device_id": acc.id,
                        "name": acc.name,
                        "room": room_name_for(&snap.rooms, acc.effective_room_id()),
                        "service_id": ch.s_id,
                        "characteristic_id": ch.c_id,
                        "status": "skipped_offline",
                        "error": "Устройство недоступно (offline); команда пропущена."
                    }));
                    continue;
                }
                match coerce_control_value(raw_value, ch) {
                    Ok(val) => targets.push((acc, ch, val)),
                    Err(err) => {
                        rejected += 1;
                        results.push(json!({
                            "device_id": acc.id,
                            "name": acc.name,
                            "room": room_name_for(&snap.rooms, acc.effective_room_id()),
                            "service_id": ch.s_id,
                            "characteristic_id": ch.c_id,
                            "status": "rejected",
                            "error": err,
                        }));
                    }
                }
            }
        }
    }

    if targets.is_empty() {
        if rejected == 0 && skipped_offline == 0 {
            return Ok(json!({
                "ok": false,
                "total": 0,
                "succeeded": 0,
                "failed": 0,
                "unconfirmed": 0,
                "not_started": 0,
                "rejected": 0,
                "skipped_offline": 0,
                "results": results,
                "message": "Подходящие управляемые устройства не найдены."
            }));
        }
        if rejected == 0 {
            return Ok(json!({
                "ok": false,
                "partial": false,
                "total": 0,
                "succeeded": 0,
                "failed": 0,
                "unconfirmed": 0,
                "not_started": 0,
                "rejected": 0,
                "skipped_offline": skipped_offline,
                "results": results,
                "message": format!("Все подходящие характеристики ({skipped_offline}) относятся к недоступным устройствам (offline); команды не отправлены."),
            }));
        }
        let offline_suffix = if skipped_offline > 0 {
            format!(" Пропущено offline-характеристик: {skipped_offline}.")
        } else {
            String::new()
        };
        return Ok(json!({
            "ok": false,
            "partial": false,
            "total": rejected,
            "succeeded": 0,
            "failed": rejected,
            "unconfirmed": 0,
            "not_started": 0,
            "rejected": rejected,
            "skipped_offline": skipped_offline,
            "results": results,
            "message": format!("Значение не подходит ни одному из {rejected} найденных устройств; команды не отправлены.{offline_suffix}"),
        }));
    }

    let mut succeeded = 0usize;
    let mut errors = 0usize;
    let mut unconfirmed = 0usize;
    let mut not_started = 0usize;
    let mut any_disconnected = false;
    let batch_start = tokio::time::Instant::now();
    results.reserve(targets.len());

    for (acc, ch, control_value) in targets {
        let a_id = if ch.a_id != 0 { ch.a_id } else { acc.id };
        let s_id = ch.s_id;
        let c_id = ch.c_id;
        let remaining = BATCH_BUDGET.saturating_sub(batch_start.elapsed());
        if remaining.is_zero() {
            not_started += 1;
            results.push(json!({
                "device_id": acc.id,
                "name": acc.name,
                "room": room_name_for(&snap.rooms, acc.effective_room_id()),
                "service_id": s_id,
                "characteristic_id": c_id,
                "status": "not_started",
                "error": "Превышен общий бюджет времени пакетной команды; запись не начата."
            }));
            continue;
        }
        let call_timeout = remaining.min(BATCH_PER_CALL_TIMEOUT);
        let res = client
            .call(
                "characteristic",
                "update",
                json!({
                    "aId": a_id,
                    "sId": s_id,
                    "cId": c_id,
                    "control": {
                        "value": control_value.to_json()
                    }
                }),
                Some(call_timeout),
            )
            .await;

        match res {
            Ok(_) => {
                succeeded += 1;
                if let Ok(mut guard) = client.cache().write() {
                    guard.update_characteristic_value(a_id, s_id, c_id, control_value);
                }
                results.push(json!({
                    "device_id": acc.id,
                    "name": acc.name,
                    "room": room_name_for(&snap.rooms, acc.effective_room_id()),
                    "service_id": s_id,
                    "characteristic_id": c_id,
                    "status": "ok"
                }));
            }
            Err(SprutError::QueueTimeout) => {
                not_started += 1;
                results.push(json!({
                    "device_id": acc.id,
                    "name": acc.name,
                    "room": room_name_for(&snap.rooms, acc.effective_room_id()),
                    "service_id": s_id,
                    "characteristic_id": c_id,
                    "status": "not_started",
                    "error": map_sprut_error(SprutError::QueueTimeout)
                }));
            }
            Err(SprutError::Timeout) => {
                unconfirmed += 1;
                results.push(json!({
                    "device_id": acc.id,
                    "name": acc.name,
                    "room": room_name_for(&snap.rooms, acc.effective_room_id()),
                    "service_id": s_id,
                    "characteristic_id": c_id,
                    "status": "unconfirmed",
                    "error": map_sprut_error(SprutError::Timeout)
                }));
            }
            Err(err) => {
                errors += 1;
                if matches!(err, SprutError::NotConnected | SprutError::NotConfigured) {
                    any_disconnected = true;
                }
                results.push(json!({
                    "device_id": acc.id,
                    "name": acc.name,
                    "room": room_name_for(&snap.rooms, acc.effective_room_id()),
                    "service_id": s_id,
                    "characteristic_id": c_id,
                    "status": "error",
                    "error": map_sprut_error(err)
                }));
            }
        }
    }

    let failed = errors + unconfirmed + not_started + rejected;
    let total = succeeded + failed;
    if succeeded == 0 && unconfirmed == 0 && any_disconnected {
        return Err("Sprut.hub недоступен: не удалось выполнить пакетную команду.".into());
    }

    let partial = succeeded > 0 && failed > 0;
    let offline_suffix = if skipped_offline > 0 {
        format!(" Пропущено offline-характеристик: {skipped_offline}.")
    } else {
        String::new()
    };
    let message = if failed == 0 {
        format!("Выполнено для {succeeded} из {total} устройств.{offline_suffix}")
    } else if partial {
        format!(
            "Выполнено частично: успешно {succeeded} из {total}, ошибок: {errors}, неподтверждено: {unconfirmed}, не начато: {not_started}, отклонено: {rejected}.{offline_suffix}"
        )
    } else {
        format!(
            "Не удалось выполнить команду (успешно 0 из {total}, ошибок: {errors}, неподтверждено: {unconfirmed}, не начато: {not_started}, отклонено: {rejected}).{offline_suffix}"
        )
    };

    Ok(json!({
        "ok": failed == 0,
        "partial": partial,
        "total": total,
        "succeeded": succeeded,
        "failed": failed,
        "unconfirmed": unconfirmed,
        "not_started": not_started,
        "rejected": rejected,
        "skipped_offline": skipped_offline,
        "results": results,
        "message": message,
    }))
}

async fn handle_run_scenario(client: &SprutClient, args: &Value) -> Result<Value, String> {
    let snap = ensure_connected(client)?;
    let index_arg = args
        .get("index")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let name_arg = args
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let scenario = if let Some(idx) = index_arg {
        let Some(s) = snap.scenarios.iter().find(|s| s.index == idx) else {
            return Ok(json!({
                "ok": false,
                "found": false,
                "message": format!("Сценарий с index «{idx}» не найден.")
            }));
        };
        s
    } else if let Some(name) = name_arg {
        let matched = match_scenarios(&snap.scenarios, name);
        if matched.is_empty() {
            return Ok(json!({
                "ok": false,
                "found": false,
                "message": format!("Сценарий «{name}» не найден.")
            }));
        }
        if matched.len() > 1 {
            return Ok(ambiguity_response(
                format!("Найдено несколько сценариев для «{name}». Уточните название."),
                matched
                    .iter()
                    .map(|s| json!({ "index": s.index, "name": s.name }))
                    .collect(),
            ));
        }
        matched[0]
    } else {
        return Err("Укажите index или name сценария.".into());
    };

    client
        .call("scenario", "run", json!({ "index": scenario.index }), None)
        .await
        .map_err(map_sprut_error)?;

    Ok(json!({
        "ok": true,
        "index": scenario.index,
        "name": scenario.name,
        "message": format!("Сценарий «{}» запущен.", scenario.name)
    }))
}

enum ResolveOutcome<'a> {
    Found(&'a Accessory),
    Ambiguous(Value),
    NotFound(String),
}

fn resolve_accessory<'a>(snap: &'a CatalogSnapshot, args: &Value) -> ResolveOutcome<'a> {
    if let Some(id) = args.get("device_id").and_then(Value::as_i64) {
        return match snap.accessories.iter().find(|a| a.id == id) {
            Some(a) => ResolveOutcome::Found(a),
            None => ResolveOutcome::NotFound(format!("Устройство с ID {id} не найдено.")),
        };
    }

    let Some(name) = args
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return ResolveOutcome::NotFound("Укажите device_id или name устройства.".into());
    };

    let room_filter = args
        .get("room")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let allowed_rooms: Option<Vec<i64>> = room_filter.map(|rq| {
        match_rooms(&snap.rooms, rq)
            .into_iter()
            .map(|r| r.id)
            .collect()
    });

    if let Some(ref rooms) = allowed_rooms
        && rooms.is_empty()
    {
        return ResolveOutcome::NotFound(format!(
            "Комната «{}» не найдена.",
            room_filter.unwrap_or_default()
        ));
    }

    let pool: Vec<&Accessory> = snap
        .accessories
        .iter()
        .filter(|a| {
            allowed_rooms
                .as_ref()
                .map(|ids| a.effective_room_id().is_some_and(|id| ids.contains(&id)))
                .unwrap_or(true)
        })
        .collect();

    let norm_q = normalize_text(name);
    let exact: Vec<&Accessory> = pool
        .iter()
        .copied()
        .filter(|a| normalize_text(&a.name) == norm_q)
        .collect();
    let matched = if !exact.is_empty() {
        exact
    } else {
        pool.into_iter()
            .filter(|a| accessory_matches_query(a, name, &snap.rooms))
            .collect()
    };

    match matched.len() {
        0 => ResolveOutcome::NotFound(format!("Устройство «{name}» не найдено.")),
        1 => ResolveOutcome::Found(matched[0]),
        _ => {
            let candidates = matched
                .iter()
                .map(|a| {
                    json!({
                        "device_id": a.id,
                        "name": a.name,
                        "room": room_name_for(&snap.rooms, a.effective_room_id()),
                    })
                })
                .collect();
            ResolveOutcome::Ambiguous(ambiguity_response(
                format!(
                    "Найдено несколько устройств для «{name}». Уточните комнату или device_id."
                ),
                candidates,
            ))
        }
    }
}

fn ambiguity_response(message: String, candidates: Vec<Value>) -> Value {
    json!({
        "ok": false,
        "ambiguous": true,
        "candidates": candidates,
        "message": message,
    })
}

fn format_accessory(acc: &Accessory, rooms: &[Room], include_sensors: bool) -> Value {
    let mut obj = json!({
        "device_id": acc.id,
        "name": acc.name,
        "online": acc.online,
        "room": room_name_for(rooms, acc.effective_room_id()),
    });
    if include_sensors {
        let mut characteristics = Vec::new();
        for svc in &acc.services {
            for ch in &svc.characteristics {
                if !ch.control.read && !ch.control.write {
                    continue;
                }
                characteristics.push(json!({
                    "service": svc.name,
                    "service_type": svc.kind,
                    "name": effective_char_name(ch),
                    "type": ch.control.kind,
                    "value": ch.control.typed_value().as_ref().map(control_value_display),
                    "read": ch.control.read,
                    "write": ch.control.write,
                }));
            }
        }
        obj["characteristics"] = json!(characteristics);
    }
    obj
}

fn room_name_for(rooms: &[Room], room_id: Option<i64>) -> Value {
    room_id
        .and_then(|id| rooms.iter().find(|r| r.id == id))
        .map(|r| Value::String(r.name.clone()))
        .unwrap_or(Value::Null)
}

fn effective_char_name(ch: &Characteristic) -> &str {
    if !ch.control.name.is_empty() {
        &ch.control.name
    } else {
        &ch.control.kind
    }
}

fn control_value_display(v: &ControlValue) -> Value {
    match v {
        ControlValue::Bool(b) => json!(b),
        ControlValue::Int(i) | ControlValue::Long(i) => json!(i),
        ControlValue::Float(f) | ControlValue::Double(f) => json!(f),
        ControlValue::String(s) => json!(s),
    }
}

fn control_value_label(v: &ControlValue) -> String {
    match v {
        ControlValue::Bool(true) => "вкл".into(),
        ControlValue::Bool(false) => "выкл".into(),
        ControlValue::Int(i) | ControlValue::Long(i) => i.to_string(),
        ControlValue::Float(f) | ControlValue::Double(f) => format!("{f:.1}"),
        ControlValue::String(s) => s.clone(),
    }
}

fn coerce_control_value(raw: &Value, ch: &Characteristic) -> Result<ControlValue, String> {
    if ch.control.kind.eq_ignore_ascii_case("colortemperature") {
        let min = ch.control.min_value.unwrap_or(50.0);
        let max = ch.control.max_value.unwrap_or(500.0);
        let mireds = parse_color_temperature_mireds(raw, min, max)?;
        return Ok(match ch.control.typed_value() {
            Some(ControlValue::Float(_)) => ControlValue::Float(mireds as f64),
            Some(ControlValue::Double(_)) => ControlValue::Double(mireds as f64),
            Some(ControlValue::Long(_)) => ControlValue::Long(mireds),
            _ => ControlValue::Int(mireds),
        });
    }

    let existing = ch.control.typed_value();

    let coerced = match existing {
        Some(ControlValue::Bool(_)) => ControlValue::Bool(parse_bool_value(raw)?),
        Some(ControlValue::Int(_)) => ControlValue::Int(parse_int_value(raw)?),
        Some(ControlValue::Long(_)) => ControlValue::Long(parse_int_value(raw)?),
        Some(ControlValue::Float(_)) => ControlValue::Float(parse_float_value(raw)?),
        Some(ControlValue::Double(_)) => ControlValue::Double(parse_float_value(raw)?),
        Some(ControlValue::String(_)) => ControlValue::String(parse_string_value(raw)),
        None => match ch.control.kind.as_str() {
            "On" | "Active" | "Mute" | "LockTargetState" => {
                ControlValue::Bool(parse_bool_value(raw)?)
            }
            _ => match raw {
                Value::Bool(b) => ControlValue::Bool(*b),
                Value::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        ControlValue::Int(i)
                    } else if let Some(f) = n.as_f64() {
                        ControlValue::Float(f)
                    } else {
                        return Err("Неподдерживаемое числовое значение.".into());
                    }
                }
                Value::String(s) => {
                    if let Some(b) = parse_bool_alias(s) {
                        ControlValue::Bool(b)
                    } else {
                        ControlValue::String(s.clone())
                    }
                }
                _ => return Err("Неподдерживаемый тип значения.".into()),
            },
        },
    };

    if let Some(num) = match &coerced {
        ControlValue::Int(i) | ControlValue::Long(i) => Some(*i as f64),
        ControlValue::Float(f) | ControlValue::Double(f) => Some(*f),
        _ => None,
    } {
        if let Some(min) = ch.control.min_value
            && num < min
        {
            return Err(format!("Значение {num} меньше допустимого минимума {min}."));
        }
        if let Some(max) = ch.control.max_value
            && num > max
        {
            return Err(format!(
                "Значение {num} больше допустимого максимума {max}."
            ));
        }
    }

    Ok(coerced)
}

fn parse_bool_alias(s: &str) -> Option<bool> {
    match normalize_text(s).as_str() {
        "true" | "1" | "on" | "yes" | "вкл" | "включить" | "включи" | "включен" | "включено"
        | "да" => Some(true),
        "false" | "0" | "off" | "no" | "выкл" | "выключить" | "выключи" | "выключен"
        | "выключено" | "нет" | "потуши" => Some(false),
        _ => None,
    }
}

fn parse_bool_value(raw: &Value) -> Result<bool, String> {
    match raw {
        Value::Bool(b) => Ok(*b),
        Value::Number(n) => match n.as_i64() {
            Some(1) => Ok(true),
            Some(0) => Ok(false),
            _ => Err("Ожидается булево значение (true/false или вкл/выкл).".into()),
        },
        Value::String(s) => parse_bool_alias(s)
            .ok_or_else(|| format!("Не удалось распознать булево значение «{s}».")),
        _ => Err("Ожидается булево значение (true/false или вкл/выкл).".into()),
    }
}

fn parse_int_value(raw: &Value) -> Result<i64, String> {
    match raw {
        Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_f64().map(|f| f.round() as i64))
            .ok_or_else(|| "Ожидается целое число.".into()),
        Value::String(s) => s
            .trim()
            .replace(',', ".")
            .parse::<f64>()
            .map(|f| f.round() as i64)
            .map_err(|_| format!("Не удалось распознать число «{s}».")),
        _ => Err("Ожидается число.".into()),
    }
}

fn parse_float_value(raw: &Value) -> Result<f64, String> {
    match raw {
        Value::Number(n) => n.as_f64().ok_or_else(|| "Ожидается число.".into()),
        Value::String(s) => s
            .trim()
            .replace(',', ".")
            .parse::<f64>()
            .map_err(|_| format!("Не удалось распознать число «{s}».")),
        _ => Err("Ожидается число.".into()),
    }
}

fn parse_string_value(raw: &Value) -> String {
    match raw {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn parse_color_temperature_mireds(raw: &Value, min_val: f64, max_val: f64) -> Result<i64, String> {
    let raw_num: f64 = match raw {
        Value::Number(n) => n
            .as_f64()
            .filter(|f| f.is_finite())
            .ok_or_else(|| "Ожидается корректное число для ColorTemperature.".to_owned())?,
        Value::String(s) => {
            let trimmed = s.trim();
            let norm = normalize_text(trimmed);
            match norm.as_str() {
                "теплый" | "warm" => 2700.0,
                "нейтральный" | "дневной" | "neutral" | "daylight" => 4000.0,
                "холодный" | "cool" | "cold" => 6000.0,
                _ => {
                    let stripped = trimmed
                        .strip_suffix('K')
                        .or_else(|| trimmed.strip_suffix('k'))
                        .or_else(|| trimmed.strip_suffix('К'))
                        .or_else(|| trimmed.strip_suffix('к'))
                        .unwrap_or(trimmed)
                        .trim()
                        .replace(',', ".");
                    stripped
                        .parse::<f64>()
                        .ok()
                        .filter(|f| f.is_finite())
                        .ok_or_else(|| {
                            format!(
                                "Не удалось распознать температуру цвета «{trimmed}» (укажите миреды, кельвины вроде 3000K или пресет: тёплый/нейтральный/холодный)."
                            )
                        })?
                }
            }
        }
        _ => {
            return Err(
                "Ожидается число или строка для ColorTemperature (миреды, кельвины или пресет)."
                    .into(),
            );
        }
    };

    let mireds = if raw_num >= 1000.0 {
        (1_000_000.0 / raw_num).round()
    } else {
        raw_num.round()
    };

    let clamped = if min_val <= max_val {
        mireds.clamp(min_val, max_val)
    } else {
        mireds
    };
    Ok(clamped.round() as i64)
}

enum CharSelectOutcome<'a> {
    Selected(&'a Characteristic),
    EarlyReturn(Value),
}

fn service_for_char<'a>(acc: &'a Accessory, ch: &Characteristic) -> Option<&'a Service> {
    acc.services.iter().find(|s| s.s_id == ch.s_id)
}

fn select_writable_characteristic<'a>(
    acc: &'a Accessory,
    char_query: &str,
    service_id: Option<i64>,
    service_name: Option<&str>,
    decorative: &DecorativeLights,
) -> CharSelectOutcome<'a> {
    let mut candidates = find_characteristics(acc, char_query);

    if let Some(sname) = service_name {
        let norm_s = normalize_text(sname);
        let exact: Vec<&Characteristic> = candidates
            .iter()
            .copied()
            .filter(|c| service_for_char(acc, c).is_some_and(|s| normalize_text(&s.name) == norm_s))
            .collect();
        if !exact.is_empty() {
            candidates = exact;
        } else {
            candidates.retain(|c| {
                service_for_char(acc, c).is_some_and(|s| text_matches_query(&s.name, sname))
            });
        }
    }
    if let Some(sid) = service_id {
        candidates.retain(|c| c.s_id == sid);
    }

    if candidates.is_empty() {
        let msg = if service_id.is_some() || service_name.is_some() {
            format!(
                "Характеристика «{char_query}» не найдена в указанном сервисе устройства «{}».",
                acc.name
            )
        } else {
            format!(
                "Характеристика «{char_query}» не найдена у устройства «{}».",
                acc.name
            )
        };
        return CharSelectOutcome::EarlyReturn(json!({
            "ok": false,
            "message": msg
        }));
    }

    let mut writable: Vec<&Characteristic> = candidates
        .iter()
        .copied()
        .filter(|c| c.control.write)
        .collect();
    if writable.is_empty() {
        return CharSelectOutcome::EarlyReturn(json!({
            "ok": false,
            "read_only": true,
            "message": format!(
                "Характеристика «{}» у устройства «{}» доступна только для чтения.",
                candidates[0].control.name, acc.name
            )
        }));
    }

    if writable.len() > 1 && service_id.is_none() && service_name.is_none() {
        let lightbulbs: Vec<&Characteristic> = writable
            .iter()
            .copied()
            .filter(|c| {
                service_for_char(acc, c).is_some_and(|s| s.kind.eq_ignore_ascii_case("lightbulb"))
            })
            .collect();
        if !lightbulbs.is_empty() {
            writable = lightbulbs;
            if writable.len() > 1 {
                let non_decorative: Vec<&Characteristic> = writable
                    .iter()
                    .copied()
                    .filter(|c| {
                        service_for_char(acc, c)
                            .is_some_and(|s| !is_decorative_light(acc, s, decorative))
                    })
                    .collect();
                if !non_decorative.is_empty() {
                    writable = non_decorative;
                }
            }
        }
    }

    if writable.len() == 1 {
        return CharSelectOutcome::Selected(writable[0]);
    }

    let items: Vec<Value> = writable
        .iter()
        .map(|c| {
            let svc_name = service_for_char(acc, c)
                .map(|s| s.name.as_str())
                .unwrap_or("");
            json!({
                "service_id": c.s_id,
                "service": svc_name,
                "characteristic_id": c.c_id,
                "name": c.control.name,
                "type": c.control.kind,
            })
        })
        .collect();
    CharSelectOutcome::EarlyReturn(ambiguity_response(
        format!(
            "У устройства «{}» несколько подходящих характеристик для «{char_query}». Уточните service_id или service.",
            acc.name
        ),
        items,
    ))
}

fn normalize_text(input: &str) -> String {
    let lower = input.to_lowercase().replace('ё', "е");
    let mut out = String::with_capacity(lower.len());
    let mut last_space = true;
    for ch in lower.chars() {
        if ch.is_alphanumeric() {
            out.push(ch);
            last_space = false;
        } else if !last_space {
            out.push(' ');
            last_space = true;
        }
    }
    out.trim().to_owned()
}

fn strip_leading_preposition(s: &str) -> &str {
    for prefix in ["в ", "на ", "из ", "у ", "по ", "во "] {
        if let Some(rest) = s.strip_prefix(prefix) {
            return rest.trim();
        }
    }
    s
}

/// Simple Russian-friendly stem comparison for room/device/scenario names.
fn stem_ru(word: &str) -> &str {
    if word.chars().count() < 5 {
        return word;
    }
    for suffix in [
        "ои", "ой", "ая", "яя", "ую", "юю", "ей", "ом", "ем", "ам", "ям", "ов", "ев", "ы", "и",
        "а", "я", "е", "у", "ю", "о",
    ] {
        if let Some(stem) = word.strip_suffix(suffix)
            && stem.chars().count() >= 3
        {
            return stem;
        }
    }
    word
}

fn text_matches_query(haystack: &str, query: &str) -> bool {
    let h = normalize_text(haystack);
    let q = strip_leading_preposition(&normalize_text(query)).to_owned();
    if q.is_empty() {
        return true;
    }
    if h == q || h.contains(&q) {
        return true;
    }
    let h_stem = stem_ru(&h);
    let q_stem = stem_ru(&q);
    !q_stem.is_empty() && (h_stem == q_stem || h.contains(q_stem))
}

fn normalize_category(raw: &str) -> Option<&'static str> {
    let norm = normalize_text(raw);
    let trimmed = norm
        .strip_prefix("весь ")
        .or_else(|| norm.strip_prefix("всю "))
        .or_else(|| norm.strip_prefix("все "))
        .unwrap_or(&norm);
    match trimmed {
        "all" | "все" | "всё" | "устройства" | "устройство" => {
            Some("all")
        }
        "light"
        | "lights"
        | "свет"
        | "освещение"
        | "лампа"
        | "лампы"
        | "лампочка"
        | "лампочки"
        | "люстра"
        | "люстры"
        | "светильник"
        | "светильники" => Some("light"),
        "socket" | "outlet" | "розетка" | "розетки" => Some("socket"),
        "sensor" | "датчик" | "датчики" | "сенсор" => Some("sensor"),
        "climate" | "thermostat" | "климат" | "термостат" | "кондиционер" | "обогреватель" => {
            Some("climate")
        }
        "cover" | "blinds" | "шторы" | "штора" | "жалюзи" => Some("cover"),
        "lock" | "замок" => Some("lock"),
        "fan" | "вентилятор" => Some("fan"),
        "switch" | "выключатель" | "выключатели" => Some("switch"),
        _ => None,
    }
}

fn service_matches_category(svc: &Service, category: &str) -> bool {
    let kind = svc.kind.to_lowercase();
    match category {
        "all" => true,
        "light" => kind == "lightbulb",
        "socket" => kind.contains("outlet") || kind.contains("socket"),
        "switch" => kind.contains("switch"),
        "cover" => kind.contains("windowcovering") || kind.contains("cover"),
        "lock" => kind.contains("lock"),
        "fan" => kind.contains("fan"),
        "climate" => {
            kind.contains("thermostat")
                || kind.contains("heater")
                || kind.contains("cooler")
                || kind.contains("humidifier")
        }
        "sensor" => {
            kind.contains("sensor")
                || kind.contains("temperature")
                || kind.contains("humidity")
                || kind.contains("motion")
                || kind.contains("contact")
                || kind.contains("leak")
                || kind.contains("smoke")
        }
        _ => true,
    }
}

fn accessory_matches_category(acc: &Accessory, category: &str) -> bool {
    acc.services
        .iter()
        .any(|s| service_matches_category(s, category))
}

const DECORATIVE_SUBSTRINGS: &[&str] = &[
    "лент",
    "гирлянд",
    "подсветк",
    "ночник",
    "рамк",
    "фоторамк",
    "фон",
];

fn is_decorative_light(acc: &Accessory, svc: &Service, configured: &DecorativeLights) -> bool {
    if !configured.is_empty() {
        let svc_a_id = if svc.a_id != 0 { svc.a_id } else { acc.id };
        return configured.matches(acc.id, svc.s_id) || configured.matches(svc_a_id, svc.s_id);
    }
    let acc_name = acc.name.to_lowercase().replace('ё', "е");
    let svc_name = svc.name.to_lowercase().replace('ё', "е");
    DECORATIVE_SUBSTRINGS
        .iter()
        .any(|needle| acc_name.contains(needle) || svc_name.contains(needle))
}

fn accessory_matches_query(acc: &Accessory, query: &str, rooms: &[Room]) -> bool {
    if text_matches_query(&acc.name, query) {
        return true;
    }
    if let Some(room_id) = acc.effective_room_id()
        && let Some(room) = rooms.iter().find(|r| r.id == room_id)
        && text_matches_query(&room.name, query)
    {
        return true;
    }
    let norm_q = normalize_text(query);
    if matches!(
        norm_q.as_str(),
        "свет"
            | "освещение"
            | "лампа"
            | "лампы"
            | "люстра"
            | "торшер"
            | "бра"
            | "светильник"
    ) && accessory_matches_category(acc, "light")
    {
        return true;
    }
    if matches!(norm_q.as_str(), "датчик" | "сенсор") && accessory_matches_category(acc, "sensor")
    {
        return true;
    }
    if matches!(norm_q.as_str(), "температура" | "градус" | "градусы")
        && acc.services.iter().any(|s| {
            s.characteristics.iter().any(|c| {
                let k = c.control.kind.to_lowercase();
                k.contains("temperature")
            })
        })
    {
        return true;
    }
    if matches!(norm_q.as_str(), "влажность")
        && acc.services.iter().any(|s| {
            s.characteristics
                .iter()
                .any(|c| c.control.kind.to_lowercase().contains("humidity"))
        })
    {
        return true;
    }
    acc.services.iter().any(|s| {
        text_matches_query(&s.name, query)
            || text_matches_query(&s.kind, query)
            || s.characteristics.iter().any(|c| {
                text_matches_query(&c.control.name, query)
                    || text_matches_query(&c.control.kind, query)
            })
    })
}

fn characteristic_aliases(raw: &str) -> Vec<&'static str> {
    match normalize_text(raw).as_str() {
        "on" | "power" | "свет" | "питание" | "вкл" | "выкл" | "состояние" =>
        {
            vec!["on"]
        }
        "brightness" | "яркость" => vec!["brightness"],
        "hue" | "цвет" | "оттенок" => vec!["hue"],
        "saturation" | "насыщенность" => vec!["saturation"],
        "colortemperature" | "температура цвета" | "теплота" => {
            vec!["colortemperature"]
        }
        "targettemperature" | "температура" | "целевая температура" => {
            vec!["targettemperature", "currenttemperature"]
        }
        "currenttemperature" | "текущая температура" => {
            vec!["currenttemperature"]
        }
        "currenthumidity" | "влажность" => {
            vec!["currentrelativehumidity", "targetrelativehumidity"]
        }
        "targetposition" | "позиция" | "положение" => vec!["targetposition"],
        "rotationspeed" | "скорость" => vec!["rotationspeed"],
        "active" | "режим" => vec!["active", "targetheatingcoolingstate"],
        _ => Vec::new(),
    }
}

fn characteristic_matches_query(ch: &Characteristic, query: &str) -> bool {
    let q_norm = normalize_text(query);
    let kind_norm = normalize_text(&ch.control.kind);
    let name_norm = normalize_text(&ch.control.name);
    if kind_norm == q_norm || name_norm == q_norm {
        return true;
    }
    let aliases = characteristic_aliases(query);
    if !aliases.is_empty() {
        let kind_compact = ch.control.kind.to_lowercase();
        if aliases.iter().any(|a| kind_compact == *a) {
            return true;
        }
    }
    false
}

fn find_characteristics<'a>(acc: &'a Accessory, query: &str) -> Vec<&'a Characteristic> {
    let mut exact = Vec::new();
    for svc in &acc.services {
        for ch in &svc.characteristics {
            if characteristic_matches_query(ch, query) {
                exact.push(ch);
            }
        }
    }
    if !exact.is_empty() {
        return exact;
    }
    let mut fuzzy = Vec::new();
    for svc in &acc.services {
        for ch in &svc.characteristics {
            if text_matches_query(&ch.control.name, query)
                || text_matches_query(&ch.control.kind, query)
            {
                fuzzy.push(ch);
            }
        }
    }
    fuzzy
}

fn match_rooms<'a>(rooms: &'a [Room], query: &str) -> Vec<&'a Room> {
    let q = strip_leading_preposition(&normalize_text(query)).to_owned();
    let exact: Vec<&Room> = rooms
        .iter()
        .filter(|r| normalize_text(&r.name) == q)
        .collect();
    if !exact.is_empty() {
        return exact;
    }
    rooms
        .iter()
        .filter(|r| text_matches_query(&r.name, &q))
        .collect()
}

fn match_groups<'a>(groups: &'a [Group], query: &str, room_id: Option<i64>) -> Vec<&'a Group> {
    let q = normalize_text(query);
    let pool: Vec<&Group> = groups
        .iter()
        .filter(|g| room_id.map(|id| g.room_id == Some(id)).unwrap_or(true))
        .collect();
    let exact: Vec<&Group> = pool
        .iter()
        .copied()
        .filter(|g| normalize_text(&g.name) == q)
        .collect();
    if !exact.is_empty() {
        return exact;
    }
    pool.into_iter()
        .filter(|g| text_matches_query(&g.name, &q))
        .collect()
}

fn match_scenarios<'a>(scenarios: &'a [Scenario], query: &str) -> Vec<&'a Scenario> {
    let q = normalize_text(query);
    let exact: Vec<&Scenario> = scenarios
        .iter()
        .filter(|s| normalize_text(&s.name) == q)
        .collect();
    if !exact.is_empty() {
        return exact;
    }
    scenarios
        .iter()
        .filter(|s| text_matches_query(&s.name, &q) || text_matches_query(&s.desc, &q))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_definitions_use_flat_yajarvis_format_and_avoid_core_names() {
        let forbidden = [
            "smart_home",
            "play_music",
            "music_control",
            "alice_command",
            "recall_conversation",
            "edit_memory",
            "switch_profile",
            "review_current_wake",
            "home_assistant",
            "xiaomi_home",
            "smart_life",
        ];

        let defs = tool_definitions();
        assert_eq!(defs.len(), 5);
        for tool in defs {
            assert_eq!(tool["type"], "function");
            assert!(
                tool.get("function").is_none(),
                "must use flat format without nested function key"
            );
            let name = tool["name"].as_str().expect("name must be string");
            assert!(
                !forbidden.contains(&name),
                "forbidden core tool name: {name}"
            );
            assert!(tool["parameters"].is_object());
        }
    }

    #[test]
    fn conversational_room_and_alias_matching() {
        let rooms = vec![
            Room {
                id: 1,
                name: "Гостиная".into(),
                ..Default::default()
            },
            Room {
                id: 2,
                name: "Спальня".into(),
                ..Default::default()
            },
        ];
        assert_eq!(match_rooms(&rooms, "в гостиной").len(), 1);
        assert_eq!(match_rooms(&rooms, "в гостиной")[0].id, 1);
        assert_eq!(match_rooms(&rooms, "спальне")[0].id, 2);
        assert_eq!(normalize_category("весь свет"), Some("light"));
        assert_eq!(normalize_category("свет"), Some("light"));
        assert_eq!(normalize_category("освещение"), Some("light"));
        assert_eq!(normalize_category("светильники"), Some("light"));
        assert_eq!(normalize_category("all"), Some("all"));
        assert_eq!(normalize_category("все"), Some("all"));
        assert_eq!(normalize_category("неизвестное"), None);
        assert_eq!(parse_bool_alias("выключи"), Some(false));
        assert_eq!(parse_bool_alias("вкл"), Some(true));
    }

    #[test]
    fn light_category_excludes_light_sensor() {
        let bulb = Service {
            a_id: 1,
            s_id: 2,
            name: "Свет".into(),
            kind: "Lightbulb".into(),
            ..Default::default()
        };
        let light_sensor = Service {
            a_id: 308,
            s_id: 2,
            name: "Датчик движения".into(),
            kind: "LightSensor".into(),
            ..Default::default()
        };
        let motion_sensor = Service {
            a_id: 110,
            s_id: 2,
            name: "Датчик движения".into(),
            kind: "MotionSensor".into(),
            ..Default::default()
        };
        let not_lightbulb = Service {
            a_id: 111,
            s_id: 2,
            name: "Не лампа".into(),
            kind: "NotLightbulb".into(),
            ..Default::default()
        };

        assert!(service_matches_category(&bulb, "light"));
        assert!(!service_matches_category(&light_sensor, "light"));
        assert!(!service_matches_category(&motion_sensor, "light"));
        assert!(!service_matches_category(&not_lightbulb, "light"));
        assert!(service_matches_category(&light_sensor, "sensor"));
    }

    #[test]
    fn decorative_light_explicit_and_fallback_matching() {
        let configured = DecorativeLights::from_value(Some(&json!("95, 7:18")));
        let main_lamp = Accessory {
            id: 10,
            name: "Люстра".into(),
            online: Some(true),
            services: vec![Service {
                a_id: 10,
                s_id: 2,
                name: "Свет".into(),
                kind: "Lightbulb".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let by_id = Accessory {
            id: 95,
            name: "Лампа у ТВ".into(),
            online: Some(true),
            services: vec![Service {
                a_id: 95,
                s_id: 2,
                name: "Свет".into(),
                kind: "Lightbulb".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let multi_svc = Accessory {
            id: 7,
            name: "Модуль".into(),
            online: Some(true),
            services: vec![
                Service {
                    a_id: 7,
                    s_id: 18,
                    name: "Подсветка".into(),
                    kind: "Lightbulb".into(),
                    ..Default::default()
                },
                Service {
                    a_id: 7,
                    s_id: 19,
                    name: "Потолок".into(),
                    kind: "Lightbulb".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        assert!(!is_decorative_light(
            &main_lamp,
            &main_lamp.services[0],
            &configured
        ));
        assert!(is_decorative_light(&by_id, &by_id.services[0], &configured));
        assert!(is_decorative_light(
            &multi_svc,
            &multi_svc.services[0],
            &configured
        ));
        assert!(!is_decorative_light(
            &multi_svc,
            &multi_svc.services[1],
            &configured
        ));

        // When explicit list is configured, substring fallback is NOT used.
        let strip_not_listed = Accessory {
            id: 20,
            name: "Светодиодная лента".into(),
            online: Some(true),
            services: vec![Service {
                a_id: 20,
                s_id: 2,
                name: "Лента".into(),
                kind: "Lightbulb".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(!is_decorative_light(
            &strip_not_listed,
            &strip_not_listed.services[0],
            &configured
        ));

        // When explicit list is empty, substring fallback applies.
        let empty = DecorativeLights::default();
        for name in [
            "Светодиодная лента",
            "Гирлянда",
            "Подсветка кухни",
            "Ночник",
            "Рамка",
            "Фоторамка",
            "Фоновый свет",
        ] {
            let acc = Accessory {
                id: 50,
                name: name.into(),
                online: Some(true),
                services: vec![Service {
                    a_id: 50,
                    s_id: 2,
                    name: "Light".into(),
                    kind: "Lightbulb".into(),
                    ..Default::default()
                }],
                ..Default::default()
            };
            assert!(
                is_decorative_light(&acc, &acc.services[0], &empty),
                "expected decorative fallback match for: {name}"
            );
        }
        assert!(!is_decorative_light(
            &main_lamp,
            &main_lamp.services[0],
            &empty
        ));
    }

    #[test]
    fn control_group_schema_exposes_include_decorative_guidance() {
        let defs = tool_definitions();
        let cg = defs
            .iter()
            .find(|t| t["name"] == "spruthub_control_group")
            .expect("spruthub_control_group missing");
        let desc = cg["description"].as_str().unwrap_or("");
        assert!(desc.contains("include_decorative"));
        assert!(desc.contains("весь свет"));
        assert_eq!(
            cg["parameters"]["properties"]["include_decorative"]["type"],
            "boolean"
        );
    }

    #[test]
    fn set_characteristic_schema_exposes_service_and_color_temp_guidance() {
        let defs = tool_definitions();
        let tool = defs
            .iter()
            .find(|t| t["name"] == "spruthub_set_characteristic")
            .expect("spruthub_set_characteristic missing");
        let desc = tool["description"].as_str().unwrap_or("");
        assert!(desc.contains("service_id"));
        assert!(desc.contains("service"));
        assert!(desc.contains("ColorTemperature"));
        assert_eq!(
            tool["parameters"]["properties"]["service_id"]["type"],
            "integer"
        );
        assert_eq!(
            tool["parameters"]["properties"]["service"]["type"],
            "string"
        );
    }

    fn make_on_char(a_id: i64, s_id: i64, c_id: i64) -> Characteristic {
        Characteristic {
            a_id,
            s_id,
            c_id,
            control: crate::protocol::CharacteristicControl {
                name: "Вкл".into(),
                kind: "On".into(),
                value: Some(json!({ "boolValue": false })),
                read: true,
                write: true,
                ..Default::default()
            },
        }
    }

    #[test]
    fn auto_selects_lightbulb_over_switch() {
        let lamp = Accessory {
            id: 17,
            name: "Прикроватный светильник".into(),
            online: Some(true),
            services: vec![
                Service {
                    a_id: 17,
                    s_id: 13,
                    name: "Лампочка".into(),
                    kind: "Lightbulb".into(),
                    characteristics: vec![make_on_char(17, 13, 1)],
                    ..Default::default()
                },
                Service {
                    a_id: 17,
                    s_id: 20,
                    name: "Луна".into(),
                    kind: "Switch".into(),
                    characteristics: vec![make_on_char(17, 20, 1)],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let empty = DecorativeLights::default();

        match select_writable_characteristic(&lamp, "On", None, None, &empty) {
            CharSelectOutcome::Selected(ch) => assert_eq!(ch.s_id, 13),
            CharSelectOutcome::EarlyReturn(v) => panic!("expected Selected(13), got {v}"),
        }

        // Explicit service_id selects the Switch "Луна".
        match select_writable_characteristic(&lamp, "On", Some(20), None, &empty) {
            CharSelectOutcome::Selected(ch) => assert_eq!(ch.s_id, 20),
            CharSelectOutcome::EarlyReturn(v) => panic!("expected Selected(20), got {v}"),
        }

        // Explicit service name selects the Switch "Луна".
        match select_writable_characteristic(&lamp, "On", None, Some("Луна"), &empty) {
            CharSelectOutcome::Selected(ch) => assert_eq!(ch.s_id, 20),
            CharSelectOutcome::EarlyReturn(v) => panic!("expected Selected(20), got {v}"),
        }
    }

    #[test]
    fn auto_selects_main_lightbulb_excluding_decorative() {
        let chandelier = Accessory {
            id: 7,
            name: "Люстра".into(),
            online: Some(true),
            services: vec![
                Service {
                    a_id: 7,
                    s_id: 13,
                    name: "Лампочка".into(),
                    kind: "Lightbulb".into(),
                    characteristics: vec![make_on_char(7, 13, 1)],
                    ..Default::default()
                },
                Service {
                    a_id: 7,
                    s_id: 18,
                    name: "Фон".into(),
                    kind: "Lightbulb".into(),
                    characteristics: vec![make_on_char(7, 18, 1)],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        // Explicit decorative_lights config excludes 7:18.
        let configured = DecorativeLights::from_value(Some(&json!("7:18")));
        match select_writable_characteristic(&chandelier, "On", None, None, &configured) {
            CharSelectOutcome::Selected(ch) => assert_eq!(ch.s_id, 13),
            CharSelectOutcome::EarlyReturn(v) => panic!("expected Selected(13), got {v}"),
        }

        // Empty decorative_lights falls back to substring ("фон").
        let empty = DecorativeLights::default();
        match select_writable_characteristic(&chandelier, "On", None, None, &empty) {
            CharSelectOutcome::Selected(ch) => assert_eq!(ch.s_id, 13),
            CharSelectOutcome::EarlyReturn(v) => panic!("expected Selected(13), got {v}"),
        }

        // Explicit service name still targets decorative service "Фон".
        match select_writable_characteristic(&chandelier, "On", None, Some("Фон"), &configured) {
            CharSelectOutcome::Selected(ch) => assert_eq!(ch.s_id, 18),
            CharSelectOutcome::EarlyReturn(v) => panic!("expected Selected(18), got {v}"),
        }
    }

    #[test]
    fn keeps_ambiguous_for_equal_switches() {
        let two_gang = Accessory {
            id: 25,
            name: "Выключатель".into(),
            online: Some(true),
            services: vec![
                Service {
                    a_id: 25,
                    s_id: 10,
                    name: "Клавиша 1".into(),
                    kind: "Switch".into(),
                    characteristics: vec![make_on_char(25, 10, 1)],
                    ..Default::default()
                },
                Service {
                    a_id: 25,
                    s_id: 11,
                    name: "Клавиша 2".into(),
                    kind: "Switch".into(),
                    characteristics: vec![make_on_char(25, 11, 1)],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let empty = DecorativeLights::default();

        match select_writable_characteristic(&two_gang, "On", None, None, &empty) {
            CharSelectOutcome::Selected(ch) => {
                panic!("expected ambiguity, got Selected({})", ch.s_id)
            }
            CharSelectOutcome::EarlyReturn(v) => {
                assert_eq!(v["ok"], false);
                assert_eq!(v["ambiguous"], true);
                assert_eq!(v["candidates"].as_array().unwrap().len(), 2);
                let msg = v["message"].as_str().unwrap_or("");
                assert!(msg.contains("service_id"));
                assert!(msg.contains("service"));
            }
        }
    }

    #[test]
    fn decorative_filter_does_not_apply_to_switches_or_drop_all_lightbulbs() {
        let empty = DecorativeLights::default();

        // Two switches where one name matches the decorative substring fallback ("Фон"):
        // must remain ambiguous because decorative filtering applies only to Lightbulb.
        let relay = Accessory {
            id: 30,
            name: "Реле".into(),
            online: Some(true),
            services: vec![
                Service {
                    a_id: 30,
                    s_id: 1,
                    name: "Основной".into(),
                    kind: "Switch".into(),
                    characteristics: vec![make_on_char(30, 1, 1)],
                    ..Default::default()
                },
                Service {
                    a_id: 30,
                    s_id: 2,
                    name: "Фон".into(),
                    kind: "Switch".into(),
                    characteristics: vec![make_on_char(30, 2, 1)],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        match select_writable_characteristic(&relay, "On", None, None, &empty) {
            CharSelectOutcome::Selected(ch) => {
                panic!(
                    "expected ambiguity for Switch relay, got Selected({})",
                    ch.s_id
                )
            }
            CharSelectOutcome::EarlyReturn(v) => {
                assert_eq!(v["ok"], false);
                assert_eq!(v["ambiguous"], true);
                assert_eq!(v["candidates"].as_array().unwrap().len(), 2);
            }
        }

        // Two lightbulbs that both match decorative filter: must remain ambiguous safely.
        let both_decorative = Accessory {
            id: 31,
            name: "Подсветка".into(),
            online: Some(true),
            services: vec![
                Service {
                    a_id: 31,
                    s_id: 1,
                    name: "Фон".into(),
                    kind: "Lightbulb".into(),
                    characteristics: vec![make_on_char(31, 1, 1)],
                    ..Default::default()
                },
                Service {
                    a_id: 31,
                    s_id: 2,
                    name: "Лента".into(),
                    kind: "Lightbulb".into(),
                    characteristics: vec![make_on_char(31, 2, 1)],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        match select_writable_characteristic(&both_decorative, "On", None, None, &empty) {
            CharSelectOutcome::Selected(ch) => {
                panic!(
                    "expected ambiguity when all lightbulbs are decorative, got Selected({})",
                    ch.s_id
                )
            }
            CharSelectOutcome::EarlyReturn(v) => {
                assert_eq!(v["ok"], false);
                assert_eq!(v["ambiguous"], true);
                assert_eq!(v["candidates"].as_array().unwrap().len(), 2);
            }
        }
    }

    #[test]
    fn conflicting_service_id_and_service_name_are_rejected() {
        let empty = DecorativeLights::default();
        let lamp = Accessory {
            id: 40,
            name: "Светильник".into(),
            online: Some(true),
            services: vec![
                Service {
                    a_id: 40,
                    s_id: 13,
                    name: "Свет".into(),
                    kind: "Lightbulb".into(),
                    characteristics: vec![make_on_char(40, 13, 1)],
                    ..Default::default()
                },
                Service {
                    a_id: 40,
                    s_id: 18,
                    name: "Свет фона".into(),
                    kind: "Lightbulb".into(),
                    characteristics: vec![make_on_char(40, 18, 1)],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        // Conflicting selectors: exact name "Свет" points to 13, but service_id is 18.
        match select_writable_characteristic(&lamp, "On", Some(18), Some("Свет"), &empty) {
            CharSelectOutcome::Selected(ch) => {
                panic!(
                    "expected rejection for conflicting selectors, got Selected({})",
                    ch.s_id
                )
            }
            CharSelectOutcome::EarlyReturn(v) => {
                assert_eq!(v["ok"], false);
                assert!(v.get("ambiguous").is_none());
            }
        }

        // Consistent selectors succeed.
        match select_writable_characteristic(&lamp, "On", Some(13), Some("Свет"), &empty) {
            CharSelectOutcome::Selected(ch) => assert_eq!(ch.s_id, 13),
            CharSelectOutcome::EarlyReturn(v) => panic!("expected Selected(13), got {v}"),
        }
        match select_writable_characteristic(&lamp, "On", Some(18), Some("Свет фона"), &empty)
        {
            CharSelectOutcome::Selected(ch) => assert_eq!(ch.s_id, 18),
            CharSelectOutcome::EarlyReturn(v) => panic!("expected Selected(18), got {v}"),
        }
    }

    #[test]
    fn converts_color_temperature_kelvins_presets_and_mireds_with_clamp() {
        let ct_char = |min: Option<f64>, max: Option<f64>| Characteristic {
            a_id: 1,
            s_id: 2,
            c_id: 3,
            control: crate::protocol::CharacteristicControl {
                name: "ColorTemperature".into(),
                kind: "ColorTemperature".into(),
                value: Some(json!({ "intValue": 250 })),
                read: true,
                write: true,
                min_value: min,
                max_value: max,
                ..Default::default()
            },
        };

        let bounded = ct_char(Some(50.0), Some(400.0));
        assert_eq!(
            coerce_control_value(&json!(3000), &bounded).unwrap(),
            ControlValue::Int(333)
        );
        assert_eq!(
            coerce_control_value(&json!("3000K"), &bounded).unwrap(),
            ControlValue::Int(333)
        );
        assert_eq!(
            coerce_control_value(&json!("4000 К"), &bounded).unwrap(),
            ControlValue::Int(250)
        );
        assert_eq!(
            coerce_control_value(&json!("тёплый"), &bounded).unwrap(),
            ControlValue::Int(370)
        );
        assert_eq!(
            coerce_control_value(&json!("теплый"), &bounded).unwrap(),
            ControlValue::Int(370)
        );
        assert_eq!(
            coerce_control_value(&json!("WARM"), &bounded).unwrap(),
            ControlValue::Int(370)
        );
        assert_eq!(
            coerce_control_value(&json!("нейтральный"), &bounded).unwrap(),
            ControlValue::Int(250)
        );
        assert_eq!(
            coerce_control_value(&json!("дневной"), &bounded).unwrap(),
            ControlValue::Int(250)
        );
        assert_eq!(
            coerce_control_value(&json!("neutral"), &bounded).unwrap(),
            ControlValue::Int(250)
        );
        assert_eq!(
            coerce_control_value(&json!("daylight"), &bounded).unwrap(),
            ControlValue::Int(250)
        );
        assert_eq!(
            coerce_control_value(&json!("холодный"), &bounded).unwrap(),
            ControlValue::Int(167)
        );
        assert_eq!(
            coerce_control_value(&json!("cool"), &bounded).unwrap(),
            ControlValue::Int(167)
        );
        assert_eq!(
            coerce_control_value(&json!("cold"), &bounded).unwrap(),
            ControlValue::Int(167)
        );

        // Clamp high mireds (2000K = 500 -> max 400).
        assert_eq!(
            coerce_control_value(&json!(2000), &bounded).unwrap(),
            ControlValue::Int(400)
        );
        // Clamp low mireds (10000K = 100, below min 153).
        let narrow = ct_char(Some(153.0), Some(370.0));
        assert_eq!(
            coerce_control_value(&json!(10000), &narrow).unwrap(),
            ControlValue::Int(153)
        );
        // Backward compatibility: values < 1000 stay as mireds (with clamp).
        assert_eq!(
            coerce_control_value(&json!(300), &bounded).unwrap(),
            ControlValue::Int(300)
        );
        assert_eq!(
            coerce_control_value(&json!(20), &bounded).unwrap(),
            ControlValue::Int(50)
        );
        assert_eq!(
            coerce_control_value(&json!(480), &bounded).unwrap(),
            ControlValue::Int(400)
        );

        // Default clamp 50..500 when min/max are absent.
        let unbounded = ct_char(None, None);
        assert_eq!(
            coerce_control_value(&json!(1500), &unbounded).unwrap(),
            ControlValue::Int(500)
        );
        assert_eq!(
            coerce_control_value(&json!(10), &unbounded).unwrap(),
            ControlValue::Int(50)
        );

        // Invalid input returns error.
        assert!(coerce_control_value(&json!("фиолетовый"), &bounded).is_err());
    }
}
