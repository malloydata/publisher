// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import ClearIcon from "@mui/icons-material/Clear";
import {
   Autocomplete,
   Box,
   Checkbox,
   CircularProgress,
   FormControl,
   FormControlLabel,
   FormHelperText,
   IconButton,
   InputAdornment,
   MenuItem,
   Paper,
   type PaperProps,
   Slider,
   Stack,
   TextField,
   Typography,
   type SxProps,
   type Theme,
} from "@mui/material";
import { AdapterDayjs } from "@mui/x-date-pickers/AdapterDayjs";
import { DatePicker } from "@mui/x-date-pickers/DatePicker";
import { LocalizationProvider } from "@mui/x-date-pickers/LocalizationProvider";
import dayjs, { type Dayjs } from "dayjs";
import utc from "dayjs/plugin/utc";
import {
   createContext,
   type FocusEvent,
   type ReactNode,
   useContext,
   useEffect,
   useRef,
   useState,
} from "react";
import { Given } from "../../client";
import { isListType, paramToGiven, pickedDayToUtc } from "./paramCodec";
import { readProseNote } from "../../utils/annotationRoute";
import { GivenValue } from "../../hooks/givenValue";
import { useSettledDraft } from "../../hooks/useSettledDraft";
import {
   type OptionSearch,
   SUGGEST_OPTION_LIMIT,
   SUGGEST_SEARCH_LIMIT,
} from "../../hooks/useSuggestOptions";
import { type OptionSearchState, useOptionSearch } from "./useOptionSearch";
import {
   decodeAtLeast,
   decodeBetween,
   decodeBooleanFilter,
   decodeDayRange,
   decodeFilterList,
   decodeTimePreset,
   encodeAtLeast,
   encodeBetween,
   encodeDayRange,
   encodeFilterList,
   encodeTimePreset,
   filterInnerType,
   isFilterType,
   isPlainFilterList,
   TIME_PRESETS,
} from "./filterValue";
import { usePublisherTheme } from "../../theme/ThemeContext";
import { renderGivenDefault } from "./utils";

dayjs.extend(utc);

/**
 * Metrics of MUI's small outlined input, which the box-less controls match so a
 * row of mixed widgets lines up: the horizontal inset of an outlined field's
 * content and helper text, and the height of the field itself.
 */
const INPUT_CONTENT_INSET = 14;
const SLIDER_FIELD_HEIGHT = 42;

export interface GivenInputProps {
   /**
    * The declaration, which carries its own presentation (`label`, `control`,
    * `rangeMin`, `rangeMax`) from the control tags on it
    * (`# label="Brand" control=select range_min=0`).
    *
    * Presentation never changes what the given means, just which widget stands
    * in for typing the value by hand. An untagged given falls back to the
    * widget its type implies, which is what notebooks have always rendered.
    */
   given: Given;
   value: GivenValue | undefined;
   onChange: (next: GivenValue) => void;
   /**
    * Options for a `select`/`multiselect`, already resolved from the given's
    * `suggest` query. Resolved by the caller rather than fetched here so this
    * stays a presentational component: the suggest query is an ordinary query
    * against the host's model, which the widget has no business knowing about.
    */
   options?: string[];
   optionsLoading?: boolean;
   /**
    * The `suggest` query for this given failed. Distinguished from an empty
    * `options` because a dropdown looks identical either way, and the two mean
    * opposite things: no values in the data, versus no answer from the server.
    * Free text still works, so the control degrades rather than locking up.
    */
   optionsFailed?: boolean;
   /**
    * The option list was cut off: more values exist than `options` holds. The
    * dropdown says so, since a value missing from it may still be in the data.
    */
   optionsTruncated?: boolean;
   /**
    * Search the whole dimension on the server as the reader types, for a list
    * that was cut off. Absent, typing filters `options` in the browser.
    */
   optionSearch?: OptionSearch;
   /**
    * The control is opening, for a caller that fetches `options` only when
    * one is wanted (see `useSuggestOptions`' `only`). Called by a picker's
    * list and by a filter button's popover; harmless to call again.
    */
   onOpen?: () => void;
}

/**
 * A given's helper text: its `# description=` tag, which the server reads into
 * `given.description`; else the older `#(description="…")` note, surfaced
 * verbatim; else the payload of each `#(doc)` note and the inner text of each
 * other `#(…)` note, so model authors still see something recognizable.
 * Undefined when nothing is renderable.
 */
function annotationHelperText(given: Given): string | undefined {
   if (given.description) return given.description;
   const rendered: string[] = [];
   for (const raw of given.annotations ?? []) {
      const trimmed = raw.trim();
      const descriptionMatch = trimmed.match(/^#\(description="([^"]*)"\)/);
      if (descriptionMatch) {
         rendered.push(descriptionMatch[1]);
         continue;
      }
      const note = readProseNote(trimmed);
      if (note?.route === "doc" || note?.route === '"') {
         if (note.payload.trim()) rendered.push(note.payload.trim());
         continue;
      }
      if (!trimmed.startsWith("#(")) continue;
      // Strip leading `#(` and trailing `)`, then push the inner content
      const inner = trimmed
         .replace(/^#\(/, "")
         .replace(/\)\s*$/, "")
         .trim();
      if (inner) rendered.push(inner);
   }
   return rendered.length > 0 ? rendered.join("\n") : undefined;
}

/**
 * Renders an input widget appropriate for the declared given type.
 * Unknown / unrecognized types fall back to a plain text input.
 *
 * Three states, distinguished so a deliberate empty/false override is not
 * confused with "use the model default":
 *   - unset (`value === undefined`) → the given is omitted from the request and
 *     the server applies the model default. Text widgets show the default as a
 *     ghost placeholder; the boolean checkbox reflects the default's value.
 *   - explicit override (any concrete value, INCLUDING `""` and `false`) → sent
 *     verbatim. A clear (×) affordance appears whenever a value is overridden —
 *     including an empty string — so typing the field empty (a deliberate `""`)
 *     is distinguishable from unset by the × being present.
 *   - revert → the × affordance calls `onChange(null)`, which drops the override
 *     (useGivensState deletes the key) and returns the widget to its unset state.
 *
 * A given's model default (if any) is also surfaced as an always-visible
 * `Default: …` helper line on every widget — including the boolean checkbox,
 * which gets a wrapping FormControl for the slot.
 */
export function GivenInput({
   given,
   value,
   onChange,
   options,
   optionsLoading,
   optionsFailed,
   optionsTruncated,
   optionSearch,
   onOpen,
}: GivenInputProps) {
   const label = given.label ?? given.name ?? "";
   const { theme: publisherTheme } = usePublisherTheme();
   const type = given.type ?? "string";
   const helperText = annotationHelperText(given);
   const defaultDisplay = renderGivenDefault(type, given.default);
   // Always-visible default caption. Test `=== undefined`, not truthiness: an
   // explicit empty-string default (`is ''`) renders as "" and must still show
   // (as `(empty)`), not be mistaken for "no default".
   const defaultLine =
      defaultDisplay !== undefined
         ? `Default: ${defaultDisplay === "" ? "(empty)" : defaultDisplay}`
         : undefined;
   // Render annotation and default on separate lines via an explicit <br/>
   // rather than a \n + `white-space: pre-line`: the latter doesn't reach the
   // TextField nested inside MUI's DatePicker, so the date helper ran together.
   // A ReactNode helperText works uniformly across every widget.
   const helperNode =
      helperText || defaultLine ? (
         <>
            {helperText}
            {helperText && defaultLine ? <br /> : null}
            {defaultLine}
         </>
      ) : undefined;

   // A picker, when the declaration asked for one. Placed ahead of the
   // type branches because `control=` is an explicit instruction and the type
   // is only an inference.
   //
   // But this picker only speaks two languages: plain strings, and the STRING
   // filter grammar. It commits through `encodeFilterList`, which is
   // `StringFilterExpression.unparse`. So `control=select` on anything else is
   // refused rather than honoured, because honouring it corrupts the value:
   // a `filter<date>` or `filter<number>` would receive string-grammar escaping
   // that the temporal and number parsers reject outright, and a `number`,
   // `date` or `boolean` given would receive a string that `givensToRequest`
   // forwards verbatim for Malloy to refuse. Falling through gives the given the
   // widget its type implies, which is the behaviour before `control=` existed.
   // `control=` IS populated now, by `readGivenControlSpec` on the server, so
   // this guard is live rather than pre-emptive.
   const pickableType = type === "string" || filterInnerType(type) === "string";
   const filterIsPickable =
      !isFilterType(type) ||
      typeof value !== "string" ||
      isPlainFilterList(value);
   // And multi-pick only for a `filter<…>`, which is the one type that can carry
   // several values in one string. A plain `string` given cannot hold a list at
   // all: `GivenValue` admits no array, and `givenToParam` refuses one rather
   // than joining it, because the codec cannot read a join back. So a
   // `multiselect` on a plain string given renders as a single-pick instead of
   // emitting something that cannot survive the address bar.
   /**
    * A value that is in force but that this control cannot render.
    *
    * Every typed branch has the same hazard: the control substitutes a blank
    * for a value of the wrong shape, so the value goes on filtering every cell
    * while the box looks empty. Shown here rather than per branch, because
    * handling it three different ways is how the date branch ended up with a
    * revert and the number branch without one.
    *
    * Read-only on purpose: an editable version swapped itself for the real
    * control the moment the typed text first parsed, taking the cursor with it.
    */
   const unrepresentable = (what: string) => (
      <TextField
         label={label}
         value={String(value)}
         error
         inputProps={{ readOnly: true }}
         helperText={
            <>
               {`Not a ${what}. Clear it to pick one.`}
               {helperNode ? <br /> : null}
               {helperNode}
            </>
         }
         slotProps={{
            input: {
               endAdornment: <ClearAdornment onClear={() => onChange(null)} />,
            },
         }}
         fullWidth
         size="small"
      />
   );

   const multiplePickable = isFilterType(type);
   const multiple = given.control === "multiselect" && multiplePickable;
   const filtered = isFilterType(type);
   const pickerControl =
      given.control === "select" || given.control === "multiselect";
   // A filter carries its selection as one string ("Nike, Levi's"); a plain
   // array-typed given carries a real array.
   //
   // Guarded by `pickerControl` because it is read only by the picker below and
   // by the condition guarding it. Computing it for every given would decode a
   // filter on every render of a control that never shows one.
   const selected: string[] = !pickerControl
      ? []
      : filtered
        ? typeof value === "string"
           ? decodeFilterList(value)
           : []
        : typeof value === "string" && value !== ""
          ? [value]
          : [];

   // What the reader is typing into the picker, for a server search of a list
   // that was cut off. Called for every given, as hooks must be; inert unless
   // the picker below renders with a search to run.
   const [typed, setTyped] = useState("");
   // The thumb(s) while the reader holds them; the value commits on release.
   const [drag, setDrag] = useState<number | number[] | null>(null);
   const gesture = useRef<number | number[] | null>(null);
   const search = useOptionSearch(
      pickerControl ? optionSearch : undefined,
      typed,
   );

   if (
      pickerControl &&
      pickableType &&
      // A picker that cannot represent the current filter would silently
      // rewrite it on the next edit: `-Nike` decodes to one opaque chip and
      // re-encodes as a literal, inverting what the filter means. Fall through
      // to the text box instead, where the author's filter stays visible and
      // editable as written.
      filterIsPickable &&
      // Same reasoning, different cause: a single-pick control has room for one
      // value and the model's filter holds several. It rendered the first and
      // dropped the rest as soon as the reader picked anything.
      !(!multiple && selected.length > 1)
   ) {
      const commit = (next: string[]) => {
         // ASK the encoder what survived; do not predict it from `next.length`.
         // `encodeFilterList` drops any value with no non-whitespace character,
         // so a single blank-looking pick (a run of spaces, a tab, an NBSP, all
         // ordinary in scraped data and passed through untouched by
         // `readOptionValues`) has length 1, skipped the revert arm below, and
         // encoded to `""`: the EMPTY filter, sent as an explicit "match
         // everything" override while the control redrew showing the model
         // default as a ghost. This is the identical drift that made a blank
         // cell drill to every row, at a second call site: `drillValueToFilter`
         // was fixed to ask the encoder and this one still predicted it.
         const encoded = filtered ? encodeFilterList(next) : undefined;
         if (next.length === 0 || encoded === "") {
            // `null` for every type, which is what the × means everywhere else
            // in this file: drop the override and let the model's own value
            // stand. This arm used to send `""` for a filter, the empty filter,
            // meaning "match everything" as an explicit override. Same button,
            // same given, opposite result set from the text box's ×, and
            // nothing on screen said which one you were about to get.
            //
            // FORECLOSED by choosing revert: a reader cannot override a
            // DECLARED default with "match everything", because the only
            // gesture for it now means revert. The honest fix is a separate
            // affordance rather than two meanings for one ×. This is now
            // REACHABLE: `control=` is populated server-side and pickers render,
            // so a given with a declared default and a picker hits it.
            onChange(null);
            return;
         }
         // One value for a non-filter given, never the array. `GivenValue`
         // admits no array at all now, and the URL codec could not round-trip
         // one anyway: `givenToParam` refuses it rather than joining on `,`,
         // because reading it back yields the joined string, not the list.
         onChange(filtered ? (encoded as string) : next[0]);
      };

      const hint = optionHint(search, optionsTruncated, optionSearch);
      return (
         <OptionHint.Provider value={hint}>
            <Autocomplete
               multiple={multiple}
               // Picking one value out of several should not put the list away;
               // MUI closes on select by default, which makes "and also Aurora"
               // cost a second click to reopen.
               disableCloseOnSelect={multiple}
               onOpen={onOpen}
               // Free text keeps the control from being a cage: the suggest query
               // returns the common values, not necessarily every legal one.
               freeSolo
               // MUI hides the dropdown arrow whenever `freeSolo` is set, which
               // left a control that HAS a list of values looking exactly like a
               // plain text box: nothing on it said the list existed, so the only
               // way to find the options was to guess that clicking would reveal
               // them. Reported independently by a reader as "the controls render
               // as text boxes rather than dropdowns"; the options were being
               // fetched and offered correctly the whole time, and only the
               // affordance was missing. Same principle as `markDrillableCells`:
               // something you can act on has to look like it.
               forcePopupIcon
               // Keeps text the reader typed but did not pick from the list. A
               // `freeSolo` Autocomplete without this discards it on blur, so a
               // value that is legal but absent from `suggest` could be typed and
               // then silently vanish.
               //
               // Single-pick only. On blur MUI's `autoSelect` also picks the
               // HIGHLIGHTED option while the list is open, and a multi-pick
               // keeps its list open after a pick with that option still
               // highlighted, so clicking away picked it a second time, which in
               // a multi-pick takes it back out: choose Aurora, click the page,
               // and the filter was gone. A multi-pick keeps typed text itself,
               // in the input's blur below.
               autoSelect={!multiple}
               // The server's matches once it has answered for exactly what is
               // typed; until then the list in hand, filtered here as usual.
               options={search.page?.values ?? options ?? []}
               // Already matched on the server, case and all: filtering them
               // again here could only hide a match.
               {...(search.page
                  ? { filterOptions: (found: string[]) => found }
                  : {})}
               onInputChange={(_event, text, reason) =>
                  // Only typing searches. MUI also sets the text on a pick and
                  // on a reset to the value, and searching for the value just
                  // picked would replace the list with that one value.
                  setTyped(reason === "input" ? text : "")
               }
               loading={optionsLoading || search.searching}
               loadingText={search.searching ? "Searching…" : "Loading…"}
               noOptionsText={
                  optionsFailed ? "Options unavailable" : "No matching values"
               }
               slots={{ paper: HintPaper }}
               value={multiple ? selected : (selected[0] ?? null)}
               onChange={(_event, next) =>
                  commit(
                     next === null
                        ? []
                        : Array.isArray(next)
                          ? (next as string[])
                          : [next as string],
                  )
               }
               renderInput={(params) => (
                  <TextField
                     {...params}
                     label={label}
                     size="small"
                     // The model's own default when it has one, as a ghost, the
                     // way every other unset control shows it. A hardcoded "All"
                     // told the reader nothing would be filtered while the query
                     // was about to run on the declared default.
                     //
                     // Except when an explicit `""` is in force. That is the EMPTY
                     // filter, so the default is precisely what is NOT running,
                     // and showing it as a ghost made the control assert one
                     // filter while the query used another.
                     placeholder={
                        selected.length !== 0
                           ? undefined
                           : value === ""
                             ? "All"
                             : (defaultDisplay ?? "All")
                     }
                     error={optionsFailed}
                     helperText={
                        optionsFailed ? (
                           <>
                              Could not load the options for this control. Type
                              a value to filter anyway.
                              {helperNode ? <br /> : null}
                              {helperNode}
                           </>
                        ) : (
                           helperNode
                        )
                     }
                     slotProps={{
                        input: {
                           ...params.InputProps,
                           endAdornment: (
                              <>
                                 {optionsLoading && (
                                    <CircularProgress size={16} />
                                 )}
                                 {params.InputProps.endAdornment}
                              </>
                           ),
                        },
                        htmlInput: {
                           ...params.inputProps,
                           onBlur: (event: FocusEvent<HTMLInputElement>) => {
                              params.inputProps.onBlur?.(event);
                              if (!multiple) return;
                              const typed = event.target.value.trim();
                              if (typed !== "" && !selected.includes(typed))
                                 commit([...selected, typed]);
                           },
                        },
                     }}
                  />
               )}
               fullWidth
            />
         </OptionHint.Provider>
      );
   }

   // A slider, when the declaration bounded the range. For a `filter<number>`
   // it has two handles and means "between", `[lo to hi]`, the same control and
   // the same spelling Malloyyo gives the same tags; with the upper handle at
   // the ceiling it collapses to the lower bound alone, `>= lo`, so a threshold
   // is still one drag. A plain `number` given is a single value and keeps one
   // handle.
   const numericFilter =
      isFilterType(type) && filterInnerType(type) === "number";
   const { rangeMin, rangeMax } = given;
   // The handles can show a closed range or a lower bound and nothing else, so
   // a `filter<number>` carrying anything else (a half-open range, an upper
   // bound alone, a negation) falls through to the text box. Otherwise the
   // decoders return undefined, the slider claims "Any" while a filter is in
   // force, and the first drag silently replaces the author's filter. Same
   // principle as the picker and the date guards above.
   const atLeast =
      numericFilter && typeof value === "string"
         ? decodeAtLeast(value)
         : undefined;
   const between =
      numericFilter && typeof value === "string"
         ? decodeBetween(value)
         : undefined;
   const sliderIsRepresentable =
      !numericFilter ||
      value === undefined ||
      value === null ||
      value === "" ||
      atLeast !== undefined ||
      between !== undefined;
   if (
      (numericFilter || type === "number") &&
      rangeMin !== undefined &&
      rangeMax !== undefined &&
      sliderIsRepresentable
   ) {
      // The filter's handles: a range as written, or a lower bound with the
      // upper handle resting at the ceiling. Undefined when nothing is set.
      const handles: [number, number] | undefined =
         between ?? (atLeast !== undefined ? [atLeast, rangeMax] : undefined);
      const current = numericFilter
         ? handles?.[0]
         : typeof value === "number"
           ? value
           : undefined;
      // Same hazard as the number and date branches: a value that cannot be
      // placed on the track would otherwise read as "Any" while still being
      // sent. Live rather than latent: `readGivenControlSpec` populates
      // `rangeMin`/`rangeMax` from the declaration's own tags.
      if (
         current === undefined &&
         value !== undefined &&
         value !== null &&
         value !== ""
      ) {
         return unrepresentable("number");
      }
      // An unset control rests at the low end, which is the no-op threshold.
      const dragged = drag !== null;
      const position = dragged
         ? Array.isArray(drag)
            ? drag[0]
            : drag
         : (current ?? rangeMin);
      // And an unset range spans the whole track, which selects everything.
      const thumbs: [number, number] = Array.isArray(drag)
         ? [drag[0], drag[1]]
         : (handles ?? [rangeMin, rangeMax]);
      // A range reads as `lo to hi`, and as `≥ lo` once the upper handle is at
      // the ceiling, which is also what the value on the wire says.
      const rangeReadout =
         thumbs[1] >= rangeMax
            ? `≥ ${thumbs[0]}`
            : `${thumbs[0]} to ${thumbs[1]}`;
      // `""` on a filter given is an explicit "no threshold" OVERRIDE, not an
      // absence: `paramToGiven` keeps it because the empty string is a value a
      // filter can mean, and `givensToRequest` sends it. Counting it as unset
      // drew "Any" with no clear affordance, so the reader could see neither
      // that an override was in force nor any way back to the model's default.
      // An explicit empty filter is an override with NO threshold, which is a
      // third state: not unset, and not `≥ position` either. Printing
      // `≥ rangeMin` for it asserted a lower bound nobody had chosen, just as
      // counting it unset had hidden that an override was in force at all.
      const emptyFilterOverride = numericFilter && value === "" && !dragged;
      const isOverridden =
         current !== undefined || emptyFilterOverride || dragged;
      // TWO LIMITATIONS here, both reachable as soon as a given carries
      // `rangeMin`/`rangeMax`, and both about the plain `number` arm rather than
      // the filter arm. Written when no server populated those fields; slice 6
      // now does, so treat these as live rather than theoretical.
      // An unset control rests its thumb at `rangeMin` while the
      // readout shows the model default, so the two disagree whenever the
      // default is not the floor; and MUI fires no onChange for a click at the
      // thumb's existing position, so the floor cannot be selected from the
      // resting state. Fixing either means seeding the thumb from the default,
      // which needs a default that parses as a number and a decision about what
      // to show when it does not.
      return (
         <FormControl fullWidth>
            {/* Drawn as an outlined field, label notched into its edge, so it
                sits in a row of selects and date pickers as one of them. A
                fieldset and legend rather than an OutlinedInput: a real input
                would add a textbox role beside the handles' own, and the legend
                names the group without painting a patch over the border. The
                box is taller than a text field (readout, track and min/max
                captions), so a neighbour's helper line sits under its own box,
                not level. */}
            <Box
               component="fieldset"
               sx={(theme) => ({
                  m: 0,
                  minWidth: 0,
                  border: publisherTheme.cardBorder,
                  borderRadius: 2,
                  px: `${INPUT_CONTENT_INSET}px`,
                  pt: 0,
                  pb: 0.75,
                  minHeight: SLIDER_FIELD_HEIGHT,
                  transition: "border-color 120ms ease-in",
                  "&:hover": { borderColor: theme.palette.text.secondary },
                  "&:focus-within": { borderColor: theme.palette.text.primary },
               })}
            >
               <Typography
                  component="legend"
                  variant="caption"
                  color="text.secondary"
                  sx={{ px: 0.5, lineHeight: 1 }}
               >
                  {label}
               </Typography>
               <Stack direction="row" alignItems="center" spacing={1}>
                  <Typography
                     variant="body2"
                     sx={{ fontWeight: "fontWeightMedium" }}
                  >
                     {/* `≥ N` only for a FILTER, whose value IS a lower
                         bound. A plain `number` given is an ordinary value, and
                         the onChange below says so by committing `picked`
                         rather than a threshold, so labelling it `≥` described
                         a query nobody was running. */}
                     {!isOverridden
                        ? numericFilter
                           ? "Any"
                           : (defaultDisplay ?? "Unset")
                        : emptyFilterOverride
                          ? "Any"
                          : numericFilter
                            ? rangeReadout
                            : String(position)}
                  </Typography>
                  {isOverridden && (
                     <ClearButton
                        // `null`, like every other × in this file: revert the
                        // override. It used to send `""` for a filter, which
                        // `decodeAtLeast` reads back as undefined, so the
                        // control redrew as "Any" and hid this button while the
                        // given was still explicitly set to the empty filter.
                        // The reader could neither see the override nor undo it.
                        onClear={() => onChange(null)}
                        sx={{ p: 0 }}
                     />
                  )}
               </Stack>
               <Slider
                  size="small"
                  min={rangeMin}
                  max={rangeMax}
                  value={numericFilter ? thumbs : position}
                  // Two handles must not cross: a swapped pair would encode a
                  // range the decoder refuses, and the control would fall
                  // through to the text box mid-drag.
                  disableSwap={numericFilter}
                  valueLabelDisplay="auto"
                  // One name per handle, so a test or a screen reader can tell
                  // them apart; a single handle keeps the plain label.
                  aria-label={numericFilter ? undefined : label}
                  getAriaLabel={
                     numericFilter
                        ? (index) =>
                             index === 0 ? `${label} from` : `${label} to`
                        : undefined
                  }
                  // MUI pads a slider vertically for a touch target, which is
                  // 26px this control cannot spare; the row above already
                  // gives the thumb somewhere to be.
                  sx={{ py: 0, mt: 0.5 }}
                  onChange={(_event, next) => {
                     gesture.current = next;
                     setDrag(next);
                  }}
                  // MUI repeats the previous gesture's value for a click that
                  // moved nothing, which would bring a cleared value back.
                  onChangeCommitted={() => {
                     const next = gesture.current;
                     gesture.current = null;
                     setDrag(null);
                     if (next === null) return;
                     if (numericFilter) {
                        const [lo, hi] = Array.isArray(next)
                           ? [next[0], next[1]]
                           : [next, next];
                        // Both handles at the ends is no filter at all, not
                        // `[min to max]`, so dragging the whole way out clears
                        // rather than leaving a filter that reads as a
                        // constraint. The upper handle at the ceiling alone is
                        // a threshold, `>= lo`, which is what it was before
                        // the range existed and what a URL from then holds.
                        if (lo <= rangeMin && hi >= rangeMax) {
                           onChange(null);
                           return;
                        }
                        onChange(
                           hi >= rangeMax
                              ? encodeAtLeast(lo)
                              : encodeBetween(lo, hi),
                        );
                        return;
                     }
                     // A plain `number` given is not a threshold, so its floor
                     // is an ordinary value and clearing there made the minimum
                     // the one number on the scale the reader could not pick.
                     onChange(Array.isArray(next) ? next[0] : next);
                  }}
               />
               <Stack direction="row" justifyContent="space-between">
                  <Typography variant="caption" color="text.secondary">
                     {rangeMin}
                  </Typography>
                  <Typography variant="caption" color="text.secondary">
                     {rangeMax}
                  </Typography>
               </Stack>
            </Box>
            {helperNode && (
               <FormHelperText sx={{ mx: `${INPUT_CONTENT_INSET}px` }}>
                  {helperNode}
               </FormHelperText>
            )}
         </FormControl>
      );
   }

   // A date-typed filter gets the same picker a plain date given gets. The
   // value is filter syntax, but a bare ISO date is valid filter syntax for
   // "on that day", so the round trip is direct.
   const dateFilterInner = isFilterType(type)
      ? filterInnerType(type)
      : undefined;
   const isDateFilter =
      dateFilterInner === "date" ||
      dateFilterInner === "timestamp" ||
      dateFilterInner === "timestamptz";
   // Only a bare `YYYY-MM-DD` is the picker's own spelling; anything else is a
   // filter expression the picker cannot represent. Unset is fine, since the
   // picker simply shows nothing.
   //
   // An explicit `""` is NOT fine and used to be allowed here. It is the empty
   // filter, a live override that `givensToRequest` sends, and a DatePicker
   // renders it byte-identical to unset: blank field, `Default: …` helper, and
   // no clear button, because MUI emits none for a field with no value. So the
   // screen said the model default was in force while the query matched every
   // row, and there was no way back. Falling through to the text box is the
   // remedy this file already uses for a filter a control cannot represent:
   // there the value is visible as written and the × reverts it.
   const bareDate =
      typeof value === "string" && /^\d{4}-\d{2}-\d{2}$/.test(value);
   const dateIsPickable = value === undefined || value === null || bareDate;
   // A time-range control for a date-typed filter that is unset, the empty
   // filter, one of the preset windows, or a range of whole days. The presets
   // are Malloyyo's, so a `filter<timestamp>` given draws the same control on
   // either host and a value set on one reads on the other. A bare day keeps
   // the single date picker below (it is what `# drill { to=self }` hands over,
   // and one day is a day, not a range); anything else the grammar can say
   // falls through to the text box, as written and editable.
   if (isDateFilter && !bareDate) {
      const state = readTimeRange(value);
      if (state !== undefined) {
         return (
            <TimeRangeControl
               label={label}
               state={state}
               onChange={onChange}
               helperNode={helperNode}
               defaultDisplay={defaultDisplay}
            />
         );
      }
   }

   // An unrepresentable date filter falls through to the text box below, for the
   // same reason a non-list string filter does: a range like
   // `2024-01-01 to 2024-02-01` handed whole to `dayjs.utc` parses as its
   // leading date, so the picker would claim a single wrong day while a range
   // was in force. The text box shows the filter as written, and editable.
   if (isDateFilter && dateIsPickable) {
      const parsed = bareDate ? dayjs.utc(value as string) : null;
      // Cleared means UNSET, `null`, not an empty filter expression. `""` is a
      // value for a filter given (the empty string is meaningful there), so it
      // reached the wire as a filter of no characters instead of dropping the
      // override.
      return (
         <SettledDatePicker
            label={label}
            committed={parsed?.isValid() ? parsed : null}
            toValue={(next) => next.format("YYYY-MM-DD")}
            onChange={onChange}
            helperText={helperNode}
         />
      );
   }

   // A `filter<boolean>` gets a dropdown of its two values. Unset and the empty
   // filter both mean no filtering; any other spelling (`=false`, `not true`,
   // `null`) falls through to the text box, where it stays as written.
   if (filterInnerType(type) === "boolean") {
      const picked =
         typeof value === "string" ? decodeBooleanFilter(value) : undefined;
      if (
         value === undefined ||
         value === null ||
         value === "" ||
         picked !== undefined
      ) {
         return (
            <BooleanFilterControl
               label={label}
               picked={picked}
               emptyOverride={value === ""}
               onChange={onChange}
               helperNode={helperNode}
               defaultDisplay={defaultDisplay}
            />
         );
      }
   }

   if (type === "boolean") {
      // Three states for a boolean. When unset, reflect the model DEFAULT so the
      // box shows what the query will actually run with (not a misleading
      // unchecked). A toggle is an explicit true/false override; the revert (×)
      // — shown only when overridden — drops the override back to the default.
      const isOverridden = typeof value === "boolean";
      // A link carrying `?FLAG=yes` reaches here as a string, which `paramToGiven`
      // passes through on purpose. Without this the checkbox rendered the model
      // DEFAULT for it, so the box said one thing while `givensToRequest` sent
      // "yes" and every cell failed, with nothing on screen to explain why.
      // No `value !== ""` carve-out here, unlike the number branch it was copied
      // from. `paramToGiven` returns null for an empty `boolean` parameter, so
      // `""` cannot reach a checkbox from a URL or a host; if one ever did, a
      // checkbox has no empty state to show it in, and saying so beats drawing
      // the model default over a value that is still being sent.
      if (!isOverridden && value !== undefined && value !== null) {
         return unrepresentable("true or false");
      }
      const defaultChecked = given.default?.trim() === "true";
      const checked = isOverridden ? value : defaultChecked;
      return (
         <FormControl>
            <Stack direction="row" alignItems="center">
               <FormControlLabel
                  control={
                     <Checkbox
                        checked={checked}
                        onChange={(e) => onChange(e.target.checked)}
                     />
                  }
                  label={label}
               />
               {isOverridden && (
                  <ClearButton onClear={() => onChange(null)} edge="end" />
               )}
            </Stack>
            {helperNode && <FormHelperText>{helperNode}</FormHelperText>}
         </FormControl>
      );
   }

   if (type === "number") {
      // Track whether a value is OVERRIDDEN, the way the string branch below
      // does, rather than whether the box happens to render non-empty. A
      // non-number renders blank, and keying the revert off that blank left
      // the user no way to clear it.
      const isOverridden = value !== undefined && value !== null;
      // `""` is an empty box, not an unreadable value. `paramToGiven` now reads
      // `?N=` as UNSET so it no longer arrives here at all, but a host passing
      // values in directly still can, and calling that "Not a number" would put
      // a red error over a field showing nothing.
      if (isOverridden && value !== "" && typeof value !== "number") {
         return unrepresentable("number");
      }
      return (
         <SettledTextField
            label={label}
            type="number"
            committed={typeof value === "number" ? String(value) : ""}
            onCommit={(text) => onChange(text === "" ? null : Number(text))}
            placeholder={defaultDisplay}
            helperText={helperNode}
            isOverridden={isOverridden}
            onClear={() => onChange(null)}
         />
      );
   }

   if (type === "date" || type === "timestamp" || type === "timestamptz") {
      // A string is read as a date first. `# drill { to=self }` onto a date
      // given hands over a bare `YYYY-MM-DD` string, not a Date, so treating
      // any non-Date as unreadable painted an error over a value the product
      // itself had just produced.
      const asDate =
         value instanceof Date
            ? value
            : typeof value === "string"
              ? ((parsed) => (parsed instanceof Date ? parsed : null))(
                   paramToGiven(type, value),
                )
              : null;
      const dateValue = asDate ? dayjs.utc(asDate) : null;
      // Same lesson as `number` above, and it bit here too. A value the codec
      // cannot read (a shared link carrying `?ORDER_DATE=last month`) is still
      // filtering every cell, but a DatePicker can only render a date, so it
      // showed blank, and the picker's own `clearable` appears only when it
      // holds one: the state was invisible AND had no revert.
      //
      // `""` is an empty control, not an unreadable value; see the number
      // branch above for the same distinction.
      const unreadable =
         value !== undefined &&
         value !== null &&
         value !== "" &&
         asDate === null;

      // Its own field rather than a badged DatePicker, which was tried twice.
      // Putting the revert in `slotProps.textField.InputProps` REPLACES the
      // picker's own "Choose date" button, because MUI merges that object
      // shallowly and ours wins outright. And passing `error` through the same
      // slot pins it: MUI's `useField` returns any defined `error` ahead of its
      // own validation, so `error: false` suppressed the picker's real errors.
      if (unreadable) return unrepresentable("date");

      // The date picker shows a format mask, not a placeholder, so the default
      // rides on the shared helper line.
      return (
         <SettledDatePicker
            label={label}
            committed={dateValue}
            // The picked day rebuilt in UTC, never `next.toDate()`, which is
            // local-mode and lands a day out. See `pickedDayToUtc`.
            toValue={(next) => pickedDayToUtc(next, asDate ?? undefined)}
            onChange={onChange}
            helperText={helperNode}
         />
      );
   }

   // A list-typed given (`string[]`, `number[]`, …) is the text box below too.
   // Its value is one string in the list form (`encodeGivenList`), which the request splits
   // (`listGivenToRequest`), so the box says how to type several.
   const listHint = isListType(type)
      ? "Separate several values with commas."
      : undefined;

   // Default: string, filter<...>, or unknown types — plain text input.
   // An empty field is a deliberate `""` override, NOT a revert: typing the
   // field empty sends "" (so gates like `$region != ''` are expressible). Only
   // the × reverts to the model default. The default ghost shows just for the
   // unset state, so an empty override (× present, no ghost) reads differently.
   const str = typeof value === "string" ? value : "";
   const isOverridden = value !== undefined && value !== null;
   return (
      <SettledTextField
         label={label}
         committed={str}
         onCommit={onChange}
         placeholder={
            isOverridden
               ? undefined
               : (defaultDisplay ??
                 (type.startsWith("filter<") ? type : undefined))
         }
         helperText={
            listHint ? (
               <>
                  {listHint}
                  {helperNode ? <br /> : null}
                  {helperNode}
               </>
            ) : (
               helperNode
            )
         }
         isOverridden={isOverridden}
         emptyOverrides
         onClear={() => onChange(null)}
      />
   );
}

/**
 * A text box that applies what is typed once the reader pauses, tabs away or
 * presses Enter, rather than on every keystroke: under autorun each applied
 * value is a wave of queries, and one wave per keystroke floods the workers.
 */
function SettledTextField({
   label,
   type,
   committed,
   onCommit,
   placeholder,
   helperText,
   isOverridden,
   emptyOverrides = false,
   onClear,
}: {
   label: string;
   type?: "number";
   committed: string;
   onCommit: (text: string) => void;
   placeholder: string | undefined;
   helperText: ReactNode;
   isOverridden: boolean;
   /** An emptied box is a deliberate `""` override, not a revert to the default. */
   emptyOverrides?: boolean;
   onClear: () => void;
}) {
   const { draft, change, reset, bind } = useSettledDraft(committed, onCommit, {
      unset: emptyOverrides && !isOverridden,
   });
   return (
      <TextField
         label={label}
         type={type}
         value={draft}
         onChange={(e) => change(e.target.value)}
         placeholder={placeholder}
         helperText={helperText}
         slotProps={{
            input: {
               endAdornment: isOverridden && (
                  <ClearAdornment
                     onClear={() => {
                        // Before the revert, so the blur it provokes finds
                        // nothing left to commit.
                        reset("");
                        onClear();
                     }}
                  />
               ),
            },
         }}
         {...bind}
         fullWidth
         size="small"
      />
   );
}

// Calendar parts, not instants: a typed day is local midnight and the committed
// one is UTC, which are equal days but different instants outside UTC.
const sameDay = (a: Dayjs | null, b: Dayjs | null) =>
   a === null || b === null
      ? a === b
      : a.year() === b.year() &&
        a.month() === b.month() &&
        a.date() === b.date();

/**
 * A day picker that applies a typed date once the reader pauses or tabs away,
 * for the same reason as `SettledTextField`: each section typed into the field
 * is a valid date of its own. A day clicked in the calendar applies at once.
 */
function SettledDatePicker({
   label,
   committed,
   toValue,
   onChange,
   helperText,
   minDate,
}: {
   label: string;
   committed: Dayjs | null;
   toValue: (picked: Dayjs) => GivenValue;
   onChange: (next: GivenValue) => void;
   helperText?: ReactNode;
   minDate?: Dayjs;
}) {
   const { draft, change, reset, bind } = useSettledDraft<Dayjs | null>(
      committed,
      // A half-typed date is an invalid Dayjs, which is not a value yet.
      (next) => {
         if (next === null) onChange(null);
         else if (next.isValid()) onChange(toValue(next));
      },
      { same: sameDay },
   );
   return (
      <LocalizationProvider dateAdapter={AdapterDayjs}>
         <DatePicker
            label={label}
            value={draft}
            minDate={minDate}
            onChange={change}
            slotProps={{
               textField: {
                  fullWidth: true,
                  size: "small",
                  helperText,
                  ...bind,
               },
               field: {
                  clearable: true,
                  onClear: () => {
                     reset(null);
                     onChange(null);
                  },
               },
               // Keeps the click from blurring, and so committing, the field first.
               clearButton: { onMouseDown: (e) => e.preventDefault() },
            }}
         />
      </LocalizationProvider>
   );
}

/**
 * The × that reverts a control to its default: one button, so every control
 * says the same thing to a screen reader and offers the same 24px target.
 */
function ClearButton({
   onClear,
   edge,
   sx,
}: {
   onClear: () => void;
   edge?: "start" | "end";
   sx?: SxProps<Theme>;
}) {
   return (
      <IconButton
         size="small"
         aria-label="Clear value"
         onClick={onClear}
         edge={edge}
         sx={[
            { minWidth: 24, minHeight: 24 },
            ...(Array.isArray(sx) ? sx : [sx]),
         ]}
      >
         <ClearIcon fontSize="small" />
      </IconButton>
   );
}

function ClearAdornment({ onClear }: { onClear: () => void }) {
   return (
      // Keeps focus in the field, so the click does not first blur it into a
      // commit of whatever was typed.
      <InputAdornment position="end" onMouseDown={(e) => e.preventDefault()}>
         <ClearButton onClear={onClear} edge="end" />
      </InputAdornment>
   );
}

const ANY_BOOLEAN = "__any__";

/**
 * A dropdown of `true` and `false` for a `filter<boolean>` given.
 *
 * Unset shows the model's own default, the way every other control does, and
 * picks nothing. An explicit `""` (the empty filter, which a URL can carry) is
 * shown as "Any" and offered only while it is in force: the gesture for "no
 * filter" is the ×, which reverts to the model default, as in the time-range
 * control.
 */
function BooleanFilterControl({
   label,
   picked,
   emptyOverride,
   onChange,
   helperNode,
   defaultDisplay,
}: {
   label: string;
   picked: "true" | "false" | undefined;
   emptyOverride: boolean;
   onChange: (next: GivenValue) => void;
   helperNode: ReactNode;
   defaultDisplay: string | undefined;
}) {
   const selected = picked ?? (emptyOverride ? ANY_BOOLEAN : "");
   const isOverridden = selected !== "";
   return (
      <Box data-testid="boolean-filter">
         <TextField
            select
            label={label}
            value={selected}
            size="small"
            fullWidth
            helperText={helperNode}
            slotProps={{
               select: {
                  displayEmpty: true,
                  renderValue: (v) =>
                     v === "true" || v === "false"
                        ? v
                        : v === ANY_BOOLEAN
                          ? "Any"
                          : defaultDisplay || "Any",
               },
               input: {
                  endAdornment: isOverridden ? (
                     <ClearButton
                        onClear={() => onChange(null)}
                        sx={{ mr: 2 }}
                     />
                  ) : undefined,
               },
            }}
            onChange={(e) => {
               // "Any" is only listed while it is already in force.
               if (e.target.value !== ANY_BOOLEAN) onChange(e.target.value);
            }}
         >
            {emptyOverride && <MenuItem value={ANY_BOOLEAN}>Any</MenuItem>}
            <MenuItem value="true">true</MenuItem>
            <MenuItem value="false">false</MenuItem>
         </TextField>
      </Box>
   );
}

/** What a time-range control is showing; undefined means it cannot show it. */
type TimeRangeState =
   | { kind: "unset" }
   /** An explicit `""`: the empty filter, matching every row, as an override. */
   | { kind: "any" }
   | { kind: "preset"; key: string }
   | { kind: "days"; firstDay: string; lastDay: string };

function readTimeRange(
   value: GivenValue | undefined,
): TimeRangeState | undefined {
   if (value === undefined || value === null) return { kind: "unset" };
   if (typeof value !== "string") return undefined;
   if (value === "") return { kind: "any" };
   const key = decodeTimePreset(value);
   if (key !== undefined) return { kind: "preset", key };
   const days = decodeDayRange(value);
   if (days !== undefined) return { kind: "days", ...days };
   return undefined;
}

const CUSTOM_RANGE = "__custom__";
const ANY_TIME = "__any__";

/**
 * Preset windows in a dropdown, with "Custom range" opening two day pickers.
 *
 * The pickers are inclusive on both ends, which is how a reader thinks about
 * "January 1st to January 31st"; `encodeDayRange` handles the half-open grammar
 * underneath. A custom range commits only once both days are picked and in
 * order: a half-filled pair sends nothing rather than a range with one
 * invented end, and the value in force meanwhile is whatever it was.
 *
 * Custom mode is local state, because choosing "Custom range" changes what is
 * on screen before it changes the value. It follows the value when the value
 * moves under it (a preset arriving from the URL, a revert), keyed on the
 * value's shape rather than on the object, so it does not re-run every render.
 */
function TimeRangeControl({
   label,
   state,
   onChange,
   helperNode,
   defaultDisplay,
}: {
   label: string;
   state: TimeRangeState;
   onChange: (next: GivenValue) => void;
   helperNode: ReactNode;
   defaultDisplay: string | undefined;
}) {
   const stateKey =
      state.kind === "days"
         ? `days:${state.firstDay}/${state.lastDay}`
         : state.kind === "preset"
           ? `preset:${state.key}`
           : state.kind;
   const [custom, setCustom] = useState(state.kind === "days");
   const [draft, setDraft] = useState<{ from?: string; to?: string }>(
      state.kind === "days" ? { from: state.firstDay, to: state.lastDay } : {},
   );
   useEffect(() => {
      if (state.kind === "days") {
         setCustom(true);
         setDraft({ from: state.firstDay, to: state.lastDay });
      } else if (state.kind !== "unset") {
         // A preset or the empty filter arrived: it is what is showing now.
         setCustom(false);
      }
      // `stateKey` stands in for `state`, whose object identity is per render.
      // eslint-disable-next-line react-hooks/exhaustive-deps
   }, [stateKey]);

   const isOverridden = state.kind !== "unset";
   const selected = custom
      ? CUSTOM_RANGE
      : state.kind === "preset"
        ? state.key
        : state.kind === "any"
          ? ANY_TIME
          : "";

   const commitDays = (next: { from?: string; to?: string }) => {
      setDraft(next);
      if (
         next.from &&
         next.to &&
         !dayjs.utc(next.to).isBefore(dayjs.utc(next.from))
      ) {
         onChange(encodeDayRange(next.from, next.to));
      }
   };

   const day = (text: string | undefined) => {
      const parsed = text ? dayjs.utc(text) : null;
      return parsed?.isValid() ? parsed : null;
   };

   return (
      <Stack direction="row" spacing={1} data-testid="time-range">
         <TextField
            select
            label={label}
            value={selected}
            size="small"
            fullWidth
            // Unset shows the model's own default as the helper line, the way
            // every other control does; the dropdown itself stays blank so it
            // does not assert a window nobody chose.
            helperText={helperNode}
            slotProps={{
               select: {
                  displayEmpty: true,
                  renderValue: (v) => {
                     if (v === CUSTOM_RANGE) return "Custom range";
                     if (v === ANY_TIME) return "Any time";
                     const preset = TIME_PRESETS.find((p) => p.key === v);
                     return preset
                        ? preset.label
                        : (defaultDisplay ?? "Any time");
                  },
               },
               input: {
                  endAdornment: isOverridden ? (
                     // Before the dropdown arrow, which MUI positions on its
                     // own; the × reverts, like every × in this file.
                     <ClearButton
                        onClear={() => {
                           setCustom(false);
                           setDraft({});
                           onChange(null);
                        }}
                        sx={{ mr: 2 }}
                     />
                  ) : undefined,
               },
            }}
            onChange={(e) => {
               const key = e.target.value;
               if (key === CUSTOM_RANGE) {
                  // Nothing committed yet: the pickers decide.
                  setCustom(true);
                  return;
               }
               setCustom(false);
               const encoded = encodeTimePreset(key);
               if (encoded !== undefined) onChange(encoded);
            }}
         >
            {/* The empty filter is showable, since a URL can carry it, but not
                offered: the gesture for "no filter" is the ×, which reverts to
                the model default rather than overriding it with everything. */}
            {state.kind === "any" && (
               <MenuItem value={ANY_TIME}>Any time</MenuItem>
            )}
            {TIME_PRESETS.map((preset) => (
               <MenuItem key={preset.key} value={preset.key}>
                  {preset.label}
               </MenuItem>
            ))}
            <MenuItem value={CUSTOM_RANGE}>Custom range</MenuItem>
         </TextField>
         {custom && (
            <>
               <SettledDatePicker
                  label="From"
                  committed={day(draft.from)}
                  toValue={(d) => d.format("YYYY-MM-DD")}
                  onChange={(next) =>
                     commitDays({
                        ...draft,
                        from: next === null ? undefined : String(next),
                     })
                  }
               />
               <SettledDatePicker
                  label="To"
                  committed={day(draft.to)}
                  minDate={day(draft.from) ?? undefined}
                  toValue={(d) => d.format("YYYY-MM-DD")}
                  onChange={(next) =>
                     commitDays({
                        ...draft,
                        to: next === null ? undefined : String(next),
                     })
                  }
               />
            </>
         )}
      </Stack>
   );
}

/** The line under a picker's options that says the list is partial, or being searched. */
const OptionHint = createContext<string | undefined>(undefined);

/**
 * The picker's dropdown, with a line under its options when there is
 * something to say about them. Read from context rather than props: MUI
 * renders the slot itself and passes it only its own props.
 */
function HintPaper({ children, ...props }: PaperProps) {
   const hint = useContext(OptionHint);
   return (
      <Paper {...props}>
         {children}
         {hint && (
            <Box
               role="note"
               sx={{
                  px: 2,
                  py: 1,
                  borderTop: 1,
                  borderColor: "divider",
                  color: "text.secondary",
                  typography: "caption",
               }}
            >
               {hint}
            </Box>
         )}
      </Paper>
   );
}

const count = (n: number) => n.toLocaleString("en-US");

/**
 * What the dropdown says about its options, if anything. Only a cut-off list
 * has something to say: a whole list needs no footnote.
 */
export function optionHint(
   search: OptionSearchState,
   truncated: boolean | undefined,
   searchable: OptionSearch | undefined,
): string | undefined {
   if (search.active) {
      if (search.searching) return "Searching all values…";
      if (search.failed)
         return `Could not search all values. Showing matches in the first ${count(SUGGEST_OPTION_LIMIT)}.`;
      if (search.page?.truncated)
         return `Showing the first ${count(SUGGEST_SEARCH_LIMIT)} matches. Keep typing to narrow them.`;
      return undefined;
   }
   if (!truncated) return undefined;
   // A named suggest query cannot be searched on the server, so the list in
   // hand is all there is to filter; a value past it can still be typed in.
   return searchable
      ? `Showing the first ${count(SUGGEST_OPTION_LIMIT)} values. Type to search them all.`
      : `Showing the first ${count(SUGGEST_OPTION_LIMIT)} values. A value not listed can still be typed.`;
}
