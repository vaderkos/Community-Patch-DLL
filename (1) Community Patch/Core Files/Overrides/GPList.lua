include('SupportFunctions')
include('CPK.lua')

local L = Locale.Lookup

local civ_db_query = DB.Query
local civ_ui_look_at = UI.LookAt
local civ_ui_do_select_city_at_plot = UI.DoSelectCityAtPlot
local civ_map_get_plot_at_index = Map.GetPlotByIndex
local civ_locale_compare = Locale.Compare

local lua_math_max = math.max
local lua_math_ceil = math.ceil
local lua_math_huge = math.huge
local lua_table_sort = table.sort
local lua_string_format = string.format

local Clamp = CPK.Math.Clamp
local RatioOf = CPK.Math.RatioOf
local AsPercentage = CPK.Misc.AsPercentage
local StringBuilder = CPK.Util.StringBuilder

local Show = CPK.UI.Control.Show
local Hide = CPK.UI.Control.Hide
local Refresh = CPK.UI.Control.Refresh
local InstanceManager = CPK.UI.Control.Instance.Manager

local ANY = {
	icon = '[ICON_GREAT_PEOPLE]',
	name = L('TXT_KEY_GP_FILTER_ALL')
}

local kinds = (function()
	local result = {}

	local sql = [[
		SELECT
			s.ID AS SpId,
			u.ID AS UcId,
			g.IconString AS GpIcon,
			g.Description AS GpDesc
		FROM GreatPersons g
			JOIN Specialists s ON g.Specialist = s.Type
			JOIN UnitClasses u ON u.Type = s.GreatPeopleUnitClass
		ORDER BY s.ID, g.ID
	]]

	for row in civ_db_query(sql) do
		result[#result + 1] = {
			spId = row.SpId --[[@as integer]],
			ucId = row.UcId --[[@as integer]],
			icon = row.GpIcon --[[@as string]],
			name = L(row.GpDesc),
		}
	end

	return result
end)()

local opts = {
	only_kind = ANY,
	sort_prop = 'turns',
	sort_desc = false,
}

local NA = L('TXT_KEY_MODDING_PROGRESSNA')
local PER_TURN = L('TXT_KEY_GP_PER_TURN')
local TURNS_NEVER = lua_math_huge

local CITY_WIDTH = 128

local SORT_BUTTONS = {
	{ control = Controls.SortByCityButton, prop = 'cityName' },
	{ control = Controls.SortByTurnButton, prop = 'turns' },
	{ control = Controls.SortByProgButton, prop = 'ratio',   desc = true },
}

--- Dropdown entry buttons by filter index: 0 is `ANY`, else a `kinds` index
--- @type table<integer, Control>
local FILTER_BUTTONS = {}

--------------------------------------------------------------------------------

--- @param valA any
--- @param valB any
--- @return boolean
local is_less = function(valA, valB)
	if type(valA) == 'string' then
		return civ_locale_compare(valA, valB) == -1
	end

	return valA < valB
end

--- @param prop string
--- @param desc boolean
--- @param rowA table
--- @param rowB table
--- @return boolean
local compare_rows = function(prop, desc, rowA, rowB)
	local valA, valB = rowA[prop], rowB[prop]

	if valA ~= valB then
		if desc then return is_less(valB, valA) end

		return is_less(valA, valB)
	end

	if rowA.turns ~= rowB.turns then
		return rowA.turns < rowB.turns
	end

	if rowA.cityName ~= rowB.cityName then
		return is_less(rowA.cityName, rowB.cityName)
	end

	return is_less(rowA.kind.name, rowB.kind.name)
end

--- @param turns number
--- @return string
local format_turns = function(turns)
	if turns == TURNS_NEVER then return NA end
	if turns > 999 then return '>999' end

	return lua_string_format('%d', turns)
end

--- @param ratio number
--- @return string
local format_percent = function(ratio)
	return AsPercentage(ratio) .. '%'
end

--- @param row table
--- @return string
local format_tooltip = function(row)
	local sb = StringBuilder.New()

	sb:Append(row.cityLabel)
	sb:Append(row.kind.icon .. ' ' .. row.kind.name)

	if row.turns ~= TURNS_NEVER then
		sb:Append('[ICON_TURNS_REMAINING] ' .. L('TXT_KEY_STR_TURNS', row.turns))
	end

	local progress = lua_string_format('%.1f', row.progress)
	local threshold = lua_string_format('%d', row.threshold)

	sb:Append(
		format_percent(row.ratio)
		.. ' (' .. progress .. '/' .. threshold .. ')'
	)

	if row.rate ~= 0 then
		sb:Append(
			(row.rate > 0 and '+' or '')
			.. format_percent(RatioOf(row.rate, row.threshold))
			.. ' ('
			.. (lua_string_format('%+.1f', row.rate):gsub('%.0$', ''))
			.. ') '
			.. PER_TURN
		)
	end

	return sb:Concat('[NEWLINE]')
end

--------------------------------------------------------------------------------

--- @param kind table
--- @param city City
--- @return table | nil
local fetch_row = function(kind, city)
	local progress =
			city:GetSpecialistGreatPersonProgressTimes100(kind.spId) / 100

	local rate = city:GetSpecialistRate(kind.spId) / 100

	if progress <= 0 and rate <= 0 then return nil end

	local threshold = city:GetSpecialistUpgradeThreshold(kind.ucId)

	local turns = rate > 0
			and lua_math_max(0, lua_math_ceil((threshold - progress) / rate))
			or TURNS_NEVER

	local cityName = city:GetName()
	local cityLabel = (city:IsCapital() and '[ICON_CAPITAL] ' or '') .. cityName

	local row = {
		kind = kind,
		rate = rate,
		pidx = city:Plot():GetIndex(),
		turns = turns,
		ratio = RatioOf(progress, threshold),
		progress = progress,
		threshold = threshold,
		cityName = cityName,
		cityLabel = cityLabel,
	}

	row.tooltip = format_tooltip(row)

	return row
end

--- @return table[]
local fetch_rows = function()
	local rows = {}
	local player = Players[Game.GetActivePlayer()]

	if not player then return rows end

	for i = 1, #kinds do
		for city in player:Cities() do
			rows[#rows + 1] = fetch_row(kinds[i], city)
		end
	end

	return rows
end

--------------------------------------------------------------------------------

--- @param act fun(plot: Plot)
--- @return fun(pidx: integer)
local if_plot = function(act)
	return function(pidx)
		local plot = civ_map_get_plot_at_index(pidx)

		if plot then act(plot) end
	end
end

local open_city = if_plot(civ_ui_do_select_city_at_plot)
local look_city = if_plot(civ_ui_look_at)

local row_mgr = InstanceManager.New({
	instance = 'GpInstance',
	onCreated = function(inst)
		inst.GpButton:RegisterCallback(Mouse.eLClick, open_city)
		inst.GpButton:RegisterCallback(Mouse.eRClick, look_city)
	end,
})

--------------------------------------------------------------------------------

--- @param row table
--- @param cur table | nil
--- @return boolean
local is_sooner = function(row, cur)
	return row.turns < (cur and cur.turns or TURNS_NEVER)
end

local Update = function()
	local rows = fetch_rows()
	local soonest = {}
	local shown = {}

	for i = 1, #rows do
		local row = rows[i]

		if is_sooner(row, soonest[row.kind]) then soonest[row.kind] = row end
		if is_sooner(row, soonest[ANY]) then soonest[ANY] = row end

		if opts.only_kind == ANY or row.kind == opts.only_kind then
			shown[#shown + 1] = row
		end
	end

	for idx = 0, #kinds do
		local kind = kinds[idx] or ANY
		local row = soonest[kind]

		FILTER_BUTTONS[idx]:SetToolTipString(row and row.tooltip or kind.name)
	end

	lua_table_sort(shown, function(a, b)
		return compare_rows(opts.sort_prop, opts.sort_desc, a, b)
	end)

	row_mgr:RecycleAcquired()

	for i = 1, #shown do
		local row = shown[i]
		local inst = row_mgr:Acquire(Controls.GpStack)

		inst.GpButton:SetVoid1(row.pidx)
		inst.GpButton:SetToolTipString(row.tooltip)

		inst.GpKindLabel:SetText(row.kind.icon)
		TruncateString(inst.GpCityLabel, CITY_WIDTH, row.cityLabel)
		inst.GpTurnLabel:SetText(format_turns(row.turns))
		inst.GpProgMeter:SetPercent(Clamp(row.ratio, 0, 1))
		inst.GpProgLabel:SetText(format_percent(row.ratio))
	end

	Refresh(Controls.GpStack, Controls.GpScroll)
end

local UpdateIfShown = function()
	if not ContextPtr:IsHidden() then Update() end
end

--------------------------------------------------------------------------------

--- @param idx integer # SORT_BUTTONS index
local on_sort = function(idx)
	local btn = SORT_BUTTONS[idx]

	if opts.sort_prop == btn.prop then
		opts.sort_desc = not opts.sort_desc
	else
		opts.sort_prop = btn.prop
		opts.sort_desc = btn.desc == true
	end

	Update()
end

for idx = 1, #SORT_BUTTONS do
	local control = SORT_BUTTONS[idx].control

	control:SetVoid1(idx)
	control:RegisterCallback(Mouse.eLClick, on_sort)
end

--------------------------------------------------------------------------------

--- @param idx integer
local on_filter = function(idx)
	opts.only_kind = kinds[idx] or ANY
	Controls.KindPullDown:GetButton():SetText(opts.only_kind.icon)

	Update()
end

for idx = 0, #kinds do
	local entry = {}

	Controls.KindPullDown:BuildEntry('KindEntry', entry)
	entry.Button:SetText((kinds[idx] or ANY).icon)
	entry.Button:SetVoid1(idx)

	FILTER_BUTTONS[idx] = entry.Button
end

Controls.KindPullDown:CalculateInternals()
Controls.KindPullDown:RegisterSelectionCallback(on_filter)
Controls.KindPullDown:GetButton():SetText(opts.only_kind.icon)

--------------------------------------------------------------------------------

local Close = function()
	Hide(ContextPtr)
	Events.OpenInfoCorner(InfoCornerID.None)
end

Controls.CloseButton:RegisterCallback(Mouse.eLClick, Close)

ContextPtr:SetShowHideHandler(function(isHide)
	if not isHide then Update() end
end)

ContextPtr:SetInputHandler(function(event, param)
	if event == KeyEvents.KeyDown and param == Keys.VK_ESCAPE then
		Close()
		return true
	end
end)

Events.OpenInfoCorner.Add(function(infoType)
	if infoType == InfoCornerID.GP then
		Show(ContextPtr)
	else
		Hide(ContextPtr)
	end
end)

LuaEvents.OpenGPList.Add(function()
	opts.only_kind = ANY
	opts.sort_prop = 'turns'
	opts.sort_desc = false
	Controls.KindPullDown:GetButton():SetText(ANY.icon)

	if ContextPtr:IsHidden() then
		Events.OpenInfoCorner(InfoCornerID.GP)
	else
		Update()
	end
end)

Events.GameplaySetActivePlayer.Add(UpdateIfShown)
Events.SerialEventGameDataDirty.Add(UpdateIfShown)
Events.SerialEventCityInfoDirty.Add(UpdateIfShown)
