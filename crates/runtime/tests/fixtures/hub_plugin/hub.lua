-- A teaching hub plugin: one view of a room and a handful of actions over the
-- host's hub_* primitives. It owns no storage.

local ALL = "!hubd-hub:hubd"
local DAY = 24 * 60 * 60

local function list(rows, make)
    local out = {}
    for _, row in ipairs(rows) do
        out[#out + 1] = make(row)
    end
    return out
end

local function entry(line)
    local row = { kind = line.kind or "note", text = line.text or "", agent = line.agent }
    if type(line.ts) == "string" then
        row.time = line.ts
    elseif type(line.ts) == "number" then
        row.ts = line.ts > 1e11 and math.floor(line.ts / 1000) or line.ts
    end
    return row
end

local function person(p)
    return { name = p.agent or p.name, note = p.status or p.note, state = p.state }
end

-- One kanban column, or nil when it has no card.
local function column(cards, closed, busy)
    local rows = {}
    for _, c in ipairs(cards.items) do
        if (c.closed and true or false) == closed then
            rows[#rows + 1] = {
                id = c.id, title = c.title, priority = c.priority, assignee = c.assignee,
                dep = c.dep, status = c.status, updated = c.updated, live = busy[c.id],
            }
        end
    end
    if #rows > 0 then
        return { tasks = cards.total, columns = { [closed and "closed" or "open"] = rows } }
    end
end

local ACTION_LIST = {
    { id = "task_add", on = "project", writes = true },
    { id = "task_set", on = "task", writes = true },
    { id = "report", writes = true },
    { id = "presence", writes = true },
}

function hub_widget_view(room)
    local vocab = hub_widgets_vocab()
    local cards = hub_task_cards(room or "")
    local tail = hub_journal_tail(room or "")
    local present = hub_presence(DAY)
    local laws = hub_laws(room or "")
    local busy = {}
    for _, p in ipairs(present) do
        if p.fresh and p.task_id and p.state ~= "waiting" and p.state ~= "exit" then
            busy[tostring(p.task_id)] = true
        end
    end
    local widgets, by_role = {}, {}
    local function part(role, data)
        if data then
            local names = vocab and vocab.by_role and vocab.by_role[role]
            local name = names and names[1]
            widgets[#widgets + 1] =
                { role = role, type = name or "HubFallback", data = name and data or nil }
            by_role[role] = widgets[#widgets].type
        end
    end
    part("kanban", column(cards, false, busy))
    part("journal", #tail > 0 and { lines = #tail, entries = list(tail, entry) })
    part("kanban", column(cards, true, busy))
    part("graph", #cards.items > 0 and { nodes = list(cards.items, function(c) return c.id end) })
    part("presence", #present > 0 and { people = list(present, person) })
    part("laws", #laws > 0 and { laws = laws })
    part("thread", #cards.items > 0 and { n = cards.total })
    local head = { view = "HubWhole", by_role = next(by_role) and by_role or nil }
    return { data = head, widgets = widgets, actions = ACTION_LIST }
end

function hub_plugin_overview(room)
    local names = list(hub_rooms(), function(r) return r.id .. "=" .. r.name end)
    return {
        rooms = #names,
        room_names = table.concat(names, ","),
        events = #hub_room_events(room or ""),
        tail = #hub_journal_tail(room or ""),
    }
end

local function named(args)
    local p = args.project
    if type(p) == "string" and p ~= "" then
        return p:match("^!hub%-(.-):hubd$") or p
    end
end

local function target(args)
    local name = named(args)
    if not name then
        local first = hub_rooms()[1]
        name = first and first.id:match("^!hub%-(.-):hubd$") or "home"
    end
    return hub_ensure_project(name)
end

local function required(args, key)
    if type(args[key]) ~= "string" or args[key] == "" then
        error("missing " .. key, 0)
    end
    return args[key]
end

local STATUS = { open = true, in_progress = true, blocked = true, done = true, closed = true }
local ACTIONS = {}

function ACTIONS.task_add(args)
    local title = required(args, args.title and "title" or "text")
    local id, project = hub_new_id(), target(args)
    hub_write_task({
        ev = "add",
        id = id,
        t = {
            id = id, text = title, project = project, status = "open", created = hub_now(),
            importance = args.priority or "normal",
            assignee = args.assignee, depends_on = args.depends_on,
        },
    })
    return { id = id, project = project }
end

function ACTIONS.task_set(args)
    local id = required(args, "id")
    if not hub_task_card(id) then
        error("unknown task " .. id, 0)
    end
    if args.status ~= nil and not STATUS[args.status] then
        error("unknown status " .. tostring(args.status), 0)
    end
    local patch = {
        status = args.status, text = args.title or args.text,
        importance = args.priority, assignee = args.assignee, depends_on = args.depends_on,
    }
    if next(patch) == nil then
        error("nothing to change", 0)
    end
    if args.status == "done" then
        patch.done = hub_now()
    end
    hub_write_task({ ev = "set", id = id, patch = patch })
    return { id = id }
end

function ACTIONS.task_list(args)
    -- args.extra: the fields unknown to the core that the cards carry
    local cards = hub_task_cards(named(args) or ALL, args.extra)
    local items = {}
    for _, c in ipairs(cards.items) do
        if args.status == nil or (args.status == "closed") == (c.closed and true or false) then
            items[#items + 1] = c
        end
    end
    return { total = cards.total, open = cards.open, items = items }
end

function ACTIONS.task_get(args)
    local id = required(args, "id")
    local events = {}
    for _, ev in ipairs(hub_tasks(ALL)) do
        if ev.id == id then
            events[#events + 1] = ev
        end
    end
    return { events = events }
end

function ACTIONS.report(args)
    local project = target(args)
    hub_write_journal({
        agent = args.agent or hub_node(), project = project, kind = args.kind or "fact",
        text = required(args, "text"), task = args.task,
    })
    return { project = project }
end

function ACTIONS.whatsnew(args)
    local name = named(args)
    local room = name and ("!hub-" .. name .. ":hubd") or ALL
    return { journal = list(hub_journal_tail(room), entry), tasks = hub_task_cards(room).items }
end

function ACTIONS.presence(args)
    if args.status or args.state then
        hub_write_presence({
            agent = args.agent or hub_node(), status = args.status, state = args.state,
        })
    end
    return { people = list(hub_presence(), person) }
end

function hub_call(tool, args)
    local action = ACTIONS[tool]
    if not action then
        error("unknown tool " .. tostring(tool), 0)
    end
    return action(args)
end

-- A role's answer and reaction leave as typed writes in the host's outbox.
local VALUE = { yes = "yes", no = "no", ["✅"] = "yes", ["❌"] = "no" }

function on_message(_, room, body)
    local card, value = tostring(body):match("^%s*answer%s+(%S+)%s+(%S+)%s*$")
    if not card or not VALUE[value] then
        return false
    end
    hub_send(room, { kind = "answer", card = card, value = VALUE[value] })
    return true
end

function on_reaction(_, room, card, key)
    if not VALUE[key] then
        return false
    end
    hub_send(room, { kind = "reaction", card = card, value = VALUE[key] })
    return true
end
