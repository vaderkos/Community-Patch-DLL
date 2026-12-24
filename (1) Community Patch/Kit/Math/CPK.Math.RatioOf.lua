--- Returns what fraction `part` is of `whole` (e.g. for `Control:SetPercent(...)`).
--- Safe against a zero `whole` - returns 0 instead of dividing by zero.
---
--- Example:
--- ```lua
--- RatioOf(1, 4) --> 0.25
--- RatioOf(5, 0) --> 0
--- ```
---
--- @param part number
--- @param whole number
--- @return number # part / whole, or 0 if whole is 0
local function RatioOf(part, whole)
	if whole == 0 then
		return 0
	end

	return part / whole
end

CPK.Math.RatioOf = RatioOf
