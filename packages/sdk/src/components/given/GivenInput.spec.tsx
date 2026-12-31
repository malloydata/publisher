// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   jest,
   mock,
} from "bun:test";
import {
   act,
   cleanup,
   fireEvent,
   render,
   screen,
} from "@testing-library/react";
import { useState } from "react";
import type { Given } from "../../client";
import type { GivenValue } from "../../hooks/givenValue";
import { GIVEN_SETTLE_MS } from "../../hooks/useSettled";
import { GivenInput } from "./GivenInput";

/**
 * Covers the three-state contract GivenInput's own doc comment specifies:
 * unset vs. an explicit override (including `""` and `false`) vs. a revert.
 * None of it had any verification before this suite.
 *
 * The distinction is not cosmetic: unset omits the given from the request so
 * the server applies the model default, while an explicit `""` is sent
 * verbatim. The only thing telling a user which state they are in is whether
 * the clear (x) affordance is showing, so each test below asserts on it.
 */

const clearButtons = () => screen.queryAllByLabelText("Clear value");

describe("GivenInput: unset vs. explicit override", () => {
   it("unset shows the model default as a placeholder and offers no revert", () => {
      render(
         <GivenInput
            given={{ name: "region", type: "string", default: "'WN'" }}
            value={undefined}
            onChange={() => {}}
         />,
      );

      const input = screen.getByLabelText("region") as HTMLInputElement;
      expect(input.value).toBe("");
      expect(input.placeholder).toBe("WN");
      // Nothing to revert to: the widget is already showing the default.
      expect(clearButtons()).toHaveLength(0);
   });

   it("an explicit empty string is an override, not an unset", () => {
      render(
         <GivenInput
            given={{ name: "region", type: "string", default: "'WN'" }}
            value=""
            onChange={() => {}}
         />,
      );

      const input = screen.getByLabelText("region") as HTMLInputElement;
      expect(input.value).toBe("");
      // The ghost default is suppressed and the revert appears, which is the
      // only thing distinguishing this from the unset case above: both render
      // an empty box.
      expect(input.placeholder).toBe("");
      expect(clearButtons()).toHaveLength(1);
   });

   it("the revert affordance reverts rather than blanking the field", () => {
      // Typed, not `mock(() => {})`: an untyped zero-arg mock makes
      // `mock.calls` an array of empty tuples, so reading `[0][0]` below does
      // not compile and nothing constrains what the component passes.
      const onChange = mock((_next: GivenValue) => {});
      render(
         <GivenInput
            given={{ name: "region", type: "string" }}
            value="CA"
            onChange={onChange}
         />,
      );

      fireEvent.click(clearButtons()[0]);

      // null, not "". `useGivensState` deletes the key on null, which is what
      // returns the given to "use the model default".
      expect(onChange).toHaveBeenCalledTimes(1);
      expect(onChange.mock.calls[0][0]).toBeNull();
   });
});

describe("GivenInput: boolean is three-state, not truthy/falsy", () => {
   it("unset reflects the model default so the box matches what will run", () => {
      render(
         <GivenInput
            given={{ name: "active", type: "boolean", default: "true" }}
            value={undefined}
            onChange={() => {}}
         />,
      );

      const box = screen.getByLabelText("active") as HTMLInputElement;
      expect(box.checked).toBe(true);
      expect(clearButtons()).toHaveLength(0);
   });

   it("an explicit false is an override, distinguishable from unset", () => {
      render(
         <GivenInput
            given={{ name: "active", type: "boolean", default: "true" }}
            value={false}
            onChange={() => {}}
         />,
      );

      const box = screen.getByLabelText("active") as HTMLInputElement;
      expect(box.checked).toBe(false);
      // Guards the `typeof value === "boolean"` test in the component. A
      // truthiness check would read `false` as unset and hide this revert,
      // stranding the user on a value the server is being sent.
      expect(clearButtons()).toHaveLength(1);
   });
});

describe("GivenInput: helper text", () => {
   it("surfaces a description annotation verbatim", () => {
      render(
         <GivenInput
            given={{
               name: "since",
               type: "string",
               annotations: ['#(description="Earliest report date")'],
            }}
            value={undefined}
            onChange={() => {}}
         />,
      );

      expect(screen.getByText("Earliest report date")).toBeDefined();
   });

   it("surfaces the `# description=` tag the server reads into given.description", () => {
      render(
         <GivenInput
            given={{
               name: "since",
               type: "string",
               description: "First day counted",
               annotations: ['# description="First day counted"'],
            }}
            value={undefined}
            onChange={() => {}}
         />,
      );

      expect(screen.getByText("First day counted")).toBeDefined();
   });

   it("surfaces a doc note's text, not its route", () => {
      render(
         <GivenInput
            given={{
               name: "region",
               type: "string",
               annotations: ["#(doc) Sales region"],
            }}
            value={undefined}
            onChange={() => {}}
         />,
      );

      expect(screen.getByText("Sales region")).toBeDefined();
      expect(screen.queryByText("doc) Sales region")).toBeNull();
   });

   it("prefers a #(doc) note to the older description spellings", () => {
      render(
         <GivenInput
            given={{
               name: "region",
               type: "string",
               description: "From the tag",
               annotations: [
                  '#(description="From the old note")',
                  "#(doc) From the doc note",
                  '# description="From the tag"',
               ],
            }}
            value={undefined}
            onChange={() => {}}
         />,
      );

      expect(screen.getByText("From the doc note")).toBeDefined();
      expect(screen.queryByText("From the tag")).toBeNull();
      expect(screen.queryByText("From the old note")).toBeNull();
   });

   it("prefers the `# description=` tag to the older #(description=) note", () => {
      render(
         <GivenInput
            given={{
               name: "region",
               type: "string",
               description: "From the tag",
               annotations: [
                  '#(description="From the old note")',
                  '# description="From the tag"',
               ],
            }}
            value={undefined}
            onChange={() => {}}
         />,
      );

      expect(screen.getByText("From the tag")).toBeDefined();
      expect(screen.queryByText("From the old note")).toBeNull();
   });

   it("shows no other note as helper text", () => {
      render(
         <GivenInput
            given={{
               name: "region",
               type: "string",
               annotations: ["#(secure)", "#(classification) pii"],
            }}
            value={undefined}
            onChange={() => {}}
         />,
      );

      expect(screen.queryByText("secure")).toBeNull();
      expect(screen.queryByText(/classification/)).toBeNull();
   });

   it("shows an explicit empty-string default as (empty), not as no default", () => {
      render(
         <GivenInput
            given={{ name: "region", type: "string", default: "''" }}
            value={undefined}
            onChange={() => {}}
         />,
      );

      // Guards the `!== undefined` test in the component: `is ''` renders as
      // "", and a truthiness check would drop the caption entirely, making a
      // real empty-string default look like no default at all.
      expect(screen.getByText("Default: (empty)")).toBeDefined();
   });
});

describe("GivenInput: number", () => {
   it("treats 0 as a value, not as absent", () => {
      render(
         <GivenInput
            given={{ name: "limit", type: "number" }}
            value={0}
            onChange={() => {}}
         />,
      );

      const input = screen.getByLabelText("limit") as HTMLInputElement;
      expect(input.value).toBe("0");
      expect(clearButtons()).toHaveLength(1);
   });

   it("still offers a revert when the value is not a number", () => {
      // Reachable through the public component API: GivenInput and GivenValue
      // are both published SDK exports, and GivenValue is a union permitting a
      // string while `type` says number.
      render(
         <GivenInput
            given={{ name: "limit", type: "number" }}
            value={"12abc"}
            onChange={() => {}}
         />,
      );

      // The box reads empty because the component substitutes "" for a
      // non-number, and passing the raw string instead would not help: a
      // browser discards it anyway on input[type=number] (checked in
      // Chromium). So the revert is the user's only route out, and it used to
      // be hidden too, because it keyed off the rendered string being
      // non-empty rather than off a value being overridden.
      expect(clearButtons()).toHaveLength(1);
   });
});

describe("GivenInput, which types are actually reachable", () => {
   // There used to be an `array<...>` branch here rendering a multi-value
   // widget, and it never matched: the server spells a list-typed given
   // `string[]`, `number[]` and so on, never `array<…>`. It is gone, and these
   // spellings land on the text box every unknown type gets. A list-typed
   // given gets that text box too, with a hint (the next test).
   for (const type of ["array<string>", "array", "record", "geography"]) {
      it(`falls back to a text box for ${type}`, () => {
         render(
            <GivenInput
               given={{ name: "tags", type }}
               value={undefined}
               onChange={() => {}}
            />,
         );
         expect(screen.queryAllByRole("combobox")).toHaveLength(0);
         expect(screen.getByLabelText("tags")).toBeDefined();
      });
   }
});

describe("GivenInput for a list-typed given", () => {
   // Its value is one string in the escaped list form, split by the request
   // (`listGivenToRequest`), so the box says how to type several.
   for (const type of ["string[]", "number[]"]) {
      it(`is a text box that says to separate values with commas, for ${type}`, () => {
         render(
            <GivenInput
               given={{ name: "STATES", type }}
               value="US-NY"
               onChange={() => {}}
            />,
         );
         expect(screen.queryAllByRole("combobox")).toHaveLength(0);
         expect(
            screen.getByText("Separate several values with commas."),
         ).toBeDefined();
      });
   }

   it("gives a scalar string given no such hint", () => {
      render(
         <GivenInput
            given={{ name: "NAME", type: "string" }}
            value="x"
            onChange={() => {}}
         />,
      );
      expect(
         screen.queryByText("Separate several values with commas."),
      ).toBeNull();
   });
});

describe("GivenInput: a control= the widget cannot honour falls through", () => {
   // The picker speaks two languages: plain strings and the STRING filter
   // grammar. Honouring `control="select"` on anything else corrupts the value,
   // a `filter<date>` would get string-grammar escaping the temporal parser
   // rejects, and a `number` given would get a string `givensToRequest` forwards
   // verbatim for Malloy to refuse. Nothing populates `control` yet, so these
   // pin the refusal before the slice that starts populating it.
   // Autocomplete pickers only. The time-range control's dropdown is a
   // combobox too, on a `<div>`; the picker this suite is about is an `<input>`.
   const pickerCount = () =>
      screen.queryAllByRole("combobox").filter((el) => el.tagName === "INPUT")
         .length;

   for (const type of ["string", "filter<string>"]) {
      it(`renders a picker for ${type}`, () => {
         render(
            <GivenInput
               given={{ name: "g", type, control: "select" }}
               value={undefined}
               onChange={() => {}}
            />,
         );
         expect(pickerCount()).toBe(1);
      });
   }

   for (const type of [
      "number",
      "boolean",
      "date",
      "timestamp",
      "filter<number>",
      "filter<date>",
   ]) {
      it(`refuses a picker for ${type} and uses the type's own widget`, () => {
         render(
            <GivenInput
               given={{ name: "g", type, control: "multiselect" }}
               value={undefined}
               onChange={() => {}}
            />,
         );
         expect(pickerCount()).toBe(0);
      });
   }
});

describe("GivenInput: a slider only claims a filter it can represent", () => {
   it("renders a slider for a lower-bound filter", () => {
      render(
         <GivenInput
            given={{
               name: "n",
               type: "filter<number>",
               rangeMin: 0,
               rangeMax: 10,
            }}
            value=">= 5"
            onChange={() => {}}
         />,
      );
      // Two handles, the lower at the bound and the upper at the ceiling.
      const sliders = screen.queryAllByRole("slider") as HTMLInputElement[];
      expect(sliders.map((s) => s.value)).toEqual(["5", "10"]);
      expect(screen.getByText("≥ 5")).toBeDefined();
   });

   it("renders a closed range on both handles", () => {
      render(
         <GivenInput
            given={{
               name: "n",
               type: "filter<number>",
               rangeMin: 0,
               rangeMax: 10,
            }}
            value="[2 to 7]"
            onChange={() => {}}
         />,
      );
      const sliders = screen.queryAllByRole("slider") as HTMLInputElement[];
      expect(sliders.map((s) => s.value)).toEqual(["2", "7"]);
      expect(screen.getByText("2 to 7")).toBeDefined();
   });

   it("still refuses a half-open range", () => {
      render(
         <GivenInput
            given={{
               name: "n",
               type: "filter<number>",
               rangeMin: 0,
               rangeMax: 10,
            }}
            value="(2 to 7]"
            onChange={() => {}}
         />,
      );
      expect(screen.queryAllByRole("slider")).toHaveLength(0);
   });

   it("keeps one handle for a plain number given", () => {
      render(
         <GivenInput
            given={{ name: "n", type: "number", rangeMin: 0, rangeMax: 10 }}
            value={4}
            onChange={() => {}}
         />,
      );
      expect(screen.queryAllByRole("slider")).toHaveLength(1);
   });

   it("falls through for a filter it cannot represent", () => {
      // Otherwise `decodeAtLeast` returns undefined, the control reads "Any"
      // while a range is in force, and the first drag replaces it silently.
      render(
         <GivenInput
            given={{
               name: "n",
               type: "filter<number>",
               rangeMin: 0,
               rangeMax: 10,
            }}
            value="1 to 5"
            onChange={() => {}}
         />,
      );
      expect(screen.queryAllByRole("slider")).toHaveLength(0);
      expect((screen.getByLabelText("n") as HTMLInputElement).value).toBe(
         "1 to 5",
      );
   });
});

describe("GivenInput: multi-pick needs a type that can carry several values", () => {
   it("is single-pick for a plain string given, even when asked for multi", () => {
      // A real array cannot survive the URL: `givenToParam` joins on `,` and
      // reading it back yields the joined string, not the list. So a plain
      // `string` given renders single-pick rather than emitting something the
      // address bar would corrupt.
      const onChange = mock((_next: GivenValue) => {});
      render(
         <GivenInput
            given={{ name: "g", type: "string", control: "multiselect" }}
            value={undefined}
            onChange={onChange}
         />,
      );
      const input = screen.getByRole("combobox");
      fireEvent.keyDown(input, { key: "ArrowDown" });
      // No chips container: a single-pick Autocomplete has no multiple slot.
      expect(screen.queryAllByRole("button", { name: /^g/ })).toHaveLength(0);
   });

   it("is multi-pick for a filter<string> given", () => {
      render(
         <GivenInput
            given={{
               name: "g",
               type: "filter<string>",
               control: "multiselect",
            }}
            value={undefined}
            onChange={() => {}}
            options={["a", "b"]}
         />,
      );
      expect(screen.queryAllByRole("combobox")).toHaveLength(1);
   });
});

describe("GivenInput: a multi-pick keeps its picks when the reader clicks away", () => {
   const given: Given = {
      name: "BRAND",
      type: "filter<string>",
      control: "multiselect",
   };

   it("does not take back the option just picked", () => {
      // The list stays open after a pick with that option highlighted, and
      // MUI's blur used to pick it again, which in a multi-pick removes it.
      const onChange = mock((_next: GivenValue) => {});
      render(
         <GivenInput
            given={given}
            value={undefined}
            onChange={onChange}
            options={["Aurora", "Levi"]}
         />,
      );
      const input = screen.getByRole("combobox");
      fireEvent.mouseDown(input);
      // A pointer hovers an option before it clicks it, which highlights it.
      const aurora = screen.getByRole("option", { name: "Aurora" });
      fireEvent.mouseMove(aurora);
      fireEvent.click(aurora);
      expect(onChange).toHaveBeenLastCalledWith("Aurora");
      fireEvent.blur(input);
      expect(onChange).toHaveBeenCalledTimes(1);
   });

   it("still keeps text typed but not picked", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(
         <GivenInput
            given={given}
            value={undefined}
            onChange={onChange}
            options={["Aurora"]}
         />,
      );
      const input = screen.getByRole("combobox");
      fireEvent.change(input, { target: { value: "Zephyr" } });
      fireEvent.blur(input);
      expect(onChange).toHaveBeenLastCalledWith("Zephyr");
   });
});

describe("GivenInput: the whole type x control matrix", () => {
   // Six guards decide which widget a given gets (`pickableType`,
   // `multiplePickable`, `filterIsPickable`, `bareDate`, `dateIsPickable`,
   // `sliderIsRepresentable`), each added for its own reason. Read one at a
   // time they are each defensible. What nothing checked is what they do as a
   // SET, so this enumerates every combination rather than sampling, and
   // the property that matters most is the last assertion: no combination falls
   // through every branch and renders nothing at all.
   const widget = () => {
      if (screen.queryAllByTestId("time-range").length) return "timerange";
      if (screen.queryAllByTestId("boolean-filter").length) return "boolfilter";
      if (screen.queryAllByRole("combobox").length) return "picker";
      if (screen.queryAllByRole("slider").length) return "slider";
      if (screen.queryAllByRole("checkbox").length) return "checkbox";
      if (screen.queryAllByRole("spinbutton").length) return "number";
      if (screen.queryAllByRole("textbox").length) return "text";
      return "NONE";
   };

   const show = (
      type: string | undefined,
      control?: string,
      range?: boolean,
      value?: GivenValue,
   ) => {
      // Explicitly, because Testing Library's automatic cleanup runs BETWEEN
      // tests: several renders inside one test otherwise stack up and every
      // query sees the previous widget too.
      cleanup();
      render(
         <GivenInput
            given={
               {
                  name: "g",
                  type,
                  control,
                  ...(range ? { rangeMin: 0, rangeMax: 10 } : {}),
               } as Given
            }
            value={value}
            onChange={() => {}}
         />,
      );
      return widget();
   };

   it("gives a picker only to the string family", () => {
      expect(show("string", "select")).toBe("picker");
      expect(show("filter<string>", "multiselect")).toBe("picker");
      // An undeclared type defaults to string, so it may pick too.
      expect(show(undefined, "select")).toBe("picker");
      // Everything else refuses, because the picker only speaks strings.
      for (const type of [
         "number",
         "boolean",
         "date",
         "timestamp",
         "timestamptz",
         "filter<number>",
         "filter<date>",
         "filter<boolean>",
      ]) {
         expect(show(type, "select")).not.toBe("picker");
      }
   });

   it("gives a slider to a bounded number, control= or not", () => {
      expect(show("number", undefined, true)).toBe("slider");
      expect(show("filter<number>", undefined, true)).toBe("slider");
      // A `control="select"` on a bounded number still gets the slider: the
      // picker refuses the type, and the slider is what the type implies.
      expect(show("number", "select", true)).toBe("slider");
      // Without bounds there is no slider to give.
      expect(show("number", undefined, false)).toBe("number");
   });

   it("leaves every other combination on its type's own widget", () => {
      expect(show("boolean", "multiselect")).toBe("checkbox");
      expect(show("date", "select")).toBe("text");
      expect(show("record", "select")).toBe("text");
   });

   it("routes on the VALUE too, not just the type and control", () => {
      // Three of the six guards read the value rather than the declaration, so
      // a matrix that only ever passes `undefined` cannot see them.
      expect(show("filter<string>", "select", false, "Nike")).toBe("picker");
      // A filter the picker cannot represent falls through to the text box, so
      // the author's filter stays visible rather than being re-encoded.
      expect(show("filter<string>", "select", false, "-Nike")).toBe("text");
      // A lower bound and a closed range both fit the handles; `1 to 5` is not
      // number-filter syntax at all and stays visible as written.
      expect(show("filter<number>", undefined, true, ">= 5")).toBe("slider");
      expect(show("filter<number>", undefined, true, "[1 to 5]")).toBe(
         "slider",
      );
      expect(show("filter<number>", undefined, true, "1 to 5")).toBe("text");
      // A date filter gets the time-range control for a window or a day range,
      // the single day picker for one day, and the text box for the rest.
      expect(show("filter<date>", undefined, false, undefined)).toBe(
         "timerange",
      );
      expect(show("filter<date>", undefined, false, "7 days")).toBe(
         "timerange",
      );
      expect(
         show(
            "filter<timestamp>",
            undefined,
            false,
            "2024-01-01 to 2024-02-01",
         ),
      ).toBe("timerange");
      expect(show("filter<date>", undefined, false, "2024-01-15")).toBe("text");
      expect(show("filter<date>", undefined, false, "last month")).toBe("text");
   });

   // One test per type rather than one test for the whole matrix. The matrix is
   // 13 types x 3 controls x 2 range states x 9 values, so a single `it` runs
   // 702 renders against bun's 5s default and tipped over it on a CI runner
   // already executing three timezone passes (5872ms, measured). Splitting also
   // means a failure names the type, which the combined assertion could not.
   const MATRIX_TYPES = [
      "string",
      "number",
      "boolean",
      "date",
      "timestamp",
      "timestamptz",
      "filter<string>",
      "filter<number>",
      "filter<date>",
      "filter<timestamp>",
      "filter<boolean>",
      "array<string>",
      "string[]",
      "record",
      undefined,
   ];

   it.each(MATRIX_TYPES)("never renders nothing, for %s", (type) => {
      const values = [
         undefined,
         "",
         "Nike",
         "-Nike",
         ">= 5",
         "1 to 5",
         "2024-01-15",
         5,
         true,
      ] as GivenValue[];
      for (const control of [undefined, "select", "multiselect"]) {
         for (const range of [false, true]) {
            for (const value of values) {
               expect(show(type, control, range, value)).not.toBe("NONE");
            }
         }
      }
   });
});

describe("GivenInput: a date value the codec cannot read", () => {
   // Four states (readable, unreadable, empty, unset) and only two of them,
   // empty and unset, look alike: both render a blank picker. The state worth
   // pinning is UNREADABLE, because a DatePicker can only display a date, so
   // the obvious rendering of `?D=last month` is a blank picker whose own
   // `clearable` never appears, which would filter every cell while being
   // invisible and impossible to revert. What this branch must do instead is
   // show the offending value and offer a revert, which is what follows.
   const DATE: Given = { name: "D", type: "date" };

   it("shows the offending value instead of rendering blank", () => {
      render(
         <GivenInput given={DATE} value="last month" onChange={() => {}} />,
      );
      expect(screen.getByDisplayValue("last month")).toBeDefined();
      expect(screen.getByText(/Not a date/)).toBeDefined();
   });

   it("does not let the user edit the unreadable value in place", () => {
      // An editable version of this field swapped itself for the picker the
      // moment the typed text first parsed, taking the cursor with it.
      render(
         <GivenInput given={DATE} value="last month" onChange={() => {}} />,
      );
      expect(screen.getByDisplayValue("last month")).toHaveProperty(
         "readOnly",
         true,
      );
   });

   it("keeps the calendar button on a readable value", () => {
      // Putting the revert in the picker's own `InputProps` REPLACED this
      // button, leaving a date control with no way to open a calendar.
      render(
         <GivenInput given={DATE} value="2024-01-05" onChange={() => {}} />,
      );
      expect(
         screen.getByRole("button", { name: /choose date/i }),
      ).toBeDefined();
   });

   it("offers a revert, which the picker's own clearable does not", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(
         <GivenInput given={DATE} value="last month" onChange={onChange} />,
      );

      fireEvent.click(screen.getByRole("button", { name: "Clear value" }));

      expect(onChange.mock.calls[0][0]).toBeNull();
   });

   it("does not pin the picker's own error state when the value is fine", () => {
      // `error` passed through `slotProps.textField` wins over MUI's internal
      // validation for BOTH values, so a hardcoded `false` silently suppressed
      // the picker's real errors.
      render(
         <GivenInput given={DATE} value="2024-01-05" onChange={() => {}} />,
      );
      expect(screen.getByRole("textbox").getAttribute("aria-invalid")).not.toBe(
         "true",
      );
   });

   it("reads a plain date string as a date rather than an error", () => {
      // `# drill { to="self" }` onto a date given hands over a bare `YYYY-MM-DD`
      // STRING, not a Date, so treating every non-Date as unreadable painted an
      // error over a value the product itself had just produced.
      render(
         <GivenInput given={DATE} value="2024-01-05" onChange={() => {}} />,
      );
      expect(screen.queryAllByText(/Not a date/)).toHaveLength(0);
   });

   it("treats an empty date value as an empty box, not an error", () => {
      render(<GivenInput given={DATE} value="" onChange={() => {}} />);
      expect(screen.queryAllByText(/Not a date/)).toHaveLength(0);
   });

   it("says nothing when the given is simply unset", () => {
      render(<GivenInput given={DATE} value={undefined} onChange={() => {}} />);
      expect(screen.queryAllByText(/Not a date/)).toHaveLength(0);
      expect(
         screen.queryAllByRole("button", { name: "Clear value" }),
      ).toHaveLength(0);
   });
});

describe("GivenInput: a number value the control cannot show", () => {
   // The same hazard as the date branch, and for a long time handled a
   // different way: the box substituted a blank, so the value went on filtering
   // every cell while the control looked empty and said nothing about it.
   const NUM: Given = { name: "N", type: "number" };

   it("shows the offending value rather than a blank box", () => {
      render(<GivenInput given={NUM} value="lots" onChange={() => {}} />);
      expect(screen.getByDisplayValue("lots")).toBeDefined();
      expect(screen.getByText(/Not a number/)).toBeDefined();
   });

   it("offers a revert", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(<GivenInput given={NUM} value="lots" onChange={onChange} />);
      fireEvent.click(screen.getByRole("button", { name: "Clear value" }));
      expect(onChange.mock.calls[0][0]).toBeNull();
   });

   it("treats an empty value as an empty box, not an error", () => {
      // `?N=` in a URL arrives as the empty string. Calling that "Not a number"
      // painted a red error over a field showing nothing at all.
      render(<GivenInput given={NUM} value="" onChange={() => {}} />);
      expect(screen.queryAllByText(/Not a number/)).toHaveLength(0);
   });

   it("leaves an ordinary number alone", () => {
      render(<GivenInput given={NUM} value={42} onChange={() => {}} />);
      expect(screen.queryAllByText(/Not a number/)).toHaveLength(0);
      expect(screen.getByDisplayValue("42")).toBeDefined();
   });
});

describe("GivenInput: a boolean value the control cannot show", () => {
   const FLAG: Given = { name: "F", type: "boolean", default: "true" };

   it("does not render the model default for a value it is still sending", () => {
      // `?F=yes` reaches here as a string, which the codec passes through on
      // purpose. The checkbox used to show the DEFAULT for it, so the box said
      // one thing while the request carried "yes" and every cell failed.
      render(<GivenInput given={FLAG} value="yes" onChange={() => {}} />);
      expect(screen.getByDisplayValue("yes")).toBeDefined();
      expect(screen.getByText(/Not a true or false/)).toBeDefined();
   });

   it("offers a revert", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(<GivenInput given={FLAG} value="yes" onChange={onChange} />);
      fireEvent.click(screen.getByRole("button", { name: "Clear value" }));
      expect(onChange.mock.calls[0][0]).toBeNull();
   });

   it("leaves a real boolean, and an unset given, alone", () => {
      render(<GivenInput given={FLAG} value={false} onChange={() => {}} />);
      expect(screen.queryAllByText(/Not a true or false/)).toHaveLength(0);
      cleanup();
      render(<GivenInput given={FLAG} value={undefined} onChange={() => {}} />);
      expect(screen.queryAllByText(/Not a true or false/)).toHaveLength(0);
   });
});

describe("GivenInput: a slider value the control cannot place", () => {
   // Latent today, because nothing populates rangeMin/rangeMax, which is why it
   // is worth pinning before anything does.
   const SLIDER: Given = {
      name: "MIN",
      type: "number",
      rangeMin: 0,
      rangeMax: 100,
   };

   it('does not read as "Any" for a value it is still sending', () => {
      render(<GivenInput given={SLIDER} value="lots" onChange={() => {}} />);
      expect(screen.getByDisplayValue("lots")).toBeDefined();
      expect(screen.getByText(/Not a number/)).toBeDefined();
   });

   it("still renders a slider for a value it can place", () => {
      render(<GivenInput given={SLIDER} value={42} onChange={() => {}} />);
      expect(screen.queryAllByText(/Not a number/)).toHaveLength(0);
      expect(screen.getByRole("slider")).toBeDefined();
   });
});

describe("GivenInput: a date renders its UTC day, whatever zone the runner is in", () => {
   // The component hydrates with `dayjs.utc(value)`, so the box shows the day
   // the server will be sent, not the day the viewer happens to be living in.
   // These two literals exist because one alone can only catch half the bug: a
   // late-UTC instant crosses the date line only for zones AHEAD of UTC, and an
   // early-UTC one only for zones BEHIND it. Both UTC days below are 1 March.
   //
   // This is the trap that shipped once already: a fixture picked without
   // checking which side of midnight it lands on in the runner's zone sits on
   // the same UTC day and cannot fail, however exotic the zone.
   const utcDay = "03/01/2024";

   it("late in the UTC day, which is the next day east of UTC", () => {
      render(
         <GivenInput
            given={{ name: "since", type: "date" }}
            value={new Date("2024-03-01T23:30:00Z")}
            onChange={() => {}}
         />,
      );
      // Reading local time here shows 03/02/2024 anywhere ahead of UTC.
      expect((screen.getByLabelText("since") as HTMLInputElement).value).toBe(
         utcDay,
      );
   });

   it("early in the UTC day, which is the day before west of UTC", () => {
      render(
         <GivenInput
            given={{ name: "since", type: "date" }}
            value={new Date("2024-03-01T00:30:00Z")}
            onChange={() => {}}
         />,
      );
      // Reading local time here shows 02/29/2024 anywhere behind UTC, and 2024
      // being a leap year makes that a doubly wrong answer.
      expect((screen.getByLabelText("since") as HTMLInputElement).value).toBe(
         utcDay,
      );
   });

   // One test case per type rather than a loop: a loop stops at the first failing
   // type and its message names neither, so dropping both from the branch costs
   // two round trips to diagnose instead of one.
   it.each(["timestamp", "timestamptz"])(
      "applies to %s, which shares the date branch",
      (type) => {
         render(
            <GivenInput
               given={{ name: "at", type }}
               value={new Date("2024-03-01T23:30:00Z")}
               onChange={() => {}}
            />,
         );
         expect((screen.getByLabelText("at") as HTMLInputElement).value).toBe(
            utcDay,
         );
      },
   );
});

describe("GivenInput: the true/false dropdown for a boolean filter", () => {
   const given: Given = { name: "FLAG", type: "filter<boolean>" };
   const dropdown = () =>
      screen
         .getAllByRole("combobox")
         .find((el) => el.tagName !== "INPUT") as HTMLElement;
   const widget = (value: GivenValue | undefined) => {
      cleanup();
      render(<GivenInput given={given} value={value} onChange={() => {}} />);
      return screen.queryAllByTestId("boolean-filter").length
         ? "dropdown"
         : "text";
   };

   it("offers true and false, and commits the one picked", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(
         <GivenInput given={given} value={undefined} onChange={onChange} />,
      );
      fireEvent.mouseDown(dropdown());
      expect(
         screen.getAllByRole("option").map((option) => option.textContent),
      ).toEqual(["true", "false"]);
      fireEvent.click(screen.getByRole("option", { name: "false" }));
      expect(onChange).toHaveBeenCalledWith("false");
   });

   it("shows an unset given as its default, with no revert", () => {
      render(
         <GivenInput
            given={{ ...given, default: "f'true'" }}
            value={undefined}
            onChange={() => {}}
         />,
      );
      expect(dropdown().textContent).toBe("true");
      expect(clearButtons()).toHaveLength(0);
   });

   it("shows a picked value, however it is spelled, and reverts it", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(<GivenInput given={given} value=" TRUE " onChange={onChange} />);
      expect(dropdown().textContent).toBe("true");
      fireEvent.click(clearButtons()[0]);
      expect(onChange).toHaveBeenCalledWith(null);
   });

   it("shows the empty filter as Any, an override it can revert", () => {
      render(<GivenInput given={given} value="" onChange={() => {}} />);
      expect(dropdown().textContent).toBe("Any");
      expect(clearButtons()).toHaveLength(1);
   });

   it("leaves any other filter in the text box, as written", () => {
      // `=false` leaves null rows out and `false` keeps them, so showing it as
      // "false" would claim a filter that is not running.
      for (const value of ["=false", "not true", "null", "asdf"]) {
         expect(widget(value)).toBe("text");
      }
      expect(widget("false")).toBe("dropdown");
   });
});

describe("GivenInput: the time-range control for a date filter", () => {
   const given: Given = { name: "PERIOD", type: "filter<timestamp>" };
   const dropdown = () =>
      screen
         .getAllByRole("combobox")
         .find((el) => el.tagName !== "INPUT") as HTMLElement;

   it("shows an unset given as blank, with no revert", () => {
      render(
         <GivenInput given={given} value={undefined} onChange={() => {}} />,
      );
      expect(screen.getByTestId("time-range")).toBeDefined();
      expect(clearButtons()).toHaveLength(0);
      expect(screen.queryAllByLabelText("From")).toHaveLength(0);
   });

   it("shows the preset a value spells, however it is spelled", () => {
      render(<GivenInput given={given} value="30 day" onChange={() => {}} />);
      expect(dropdown().textContent).toBe("Last 30 days");
      expect(clearButtons()).toHaveLength(1);
   });

   it("commits a picked preset in Malloy's filter grammar", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(
         <GivenInput given={given} value={undefined} onChange={onChange} />,
      );
      fireEvent.mouseDown(dropdown());
      fireEvent.click(screen.getByRole("option", { name: "Last 7 days" }));
      expect(onChange).toHaveBeenCalledWith("7 days");
   });

   it("opens two day pickers for a custom range, committing nothing yet", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(
         <GivenInput given={given} value={undefined} onChange={onChange} />,
      );
      fireEvent.mouseDown(dropdown());
      fireEvent.click(screen.getByRole("option", { name: "Custom range" }));
      expect(screen.getByLabelText("From")).toBeDefined();
      expect(screen.getByLabelText("To")).toBeDefined();
      expect(onChange).not.toHaveBeenCalled();
   });

   it("shows a day range as the inclusive days it selects", () => {
      render(
         <GivenInput
            given={given}
            value="2024-01-01 to 2024-02-01"
            onChange={() => {}}
         />,
      );
      expect(dropdown().textContent).toBe("Custom range");
      expect((screen.getByLabelText("From") as HTMLInputElement).value).toBe(
         "01/01/2024",
      );
      expect((screen.getByLabelText("To") as HTMLInputElement).value).toBe(
         "01/31/2024",
      );
   });

   it("shows the empty filter as an override it can revert", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(<GivenInput given={given} value="" onChange={onChange} />);
      expect(dropdown().textContent).toBe("Any time");
      fireEvent.click(clearButtons()[0]);
      expect(onChange).toHaveBeenCalledWith(null);
   });

   it("leaves a filter it cannot show in the text box, as written", () => {
      render(
         <GivenInput given={given} value="last month" onChange={() => {}} />,
      );
      expect(screen.queryAllByTestId("time-range")).toHaveLength(0);
      expect((screen.getByLabelText("PERIOD") as HTMLInputElement).value).toBe(
         "last month",
      );
   });

   it("keeps the single day picker for one day", () => {
      render(
         <GivenInput given={given} value="2024-01-15" onChange={() => {}} />,
      );
      expect(screen.queryAllByTestId("time-range")).toHaveLength(0);
      expect(screen.getByLabelText("PERIOD")).toBeDefined();
   });
});

describe("GivenInput: the range slider's commits", () => {
   const given: Given = {
      name: "n",
      type: "filter<number>",
      rangeMin: 0,
      rangeMax: 10,
   };
   const handles = () => screen.getAllByRole("slider") as HTMLInputElement[];

   it("writes a closed range when the upper handle is inside the track", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(<GivenInput given={given} value="[2 to 7]" onChange={onChange} />);
      fireEvent.change(handles()[1], { target: { value: "6" } });
      expect(onChange).toHaveBeenCalledWith("[2 to 6]");
   });

   it("collapses to a threshold once the upper handle reaches the ceiling", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(<GivenInput given={given} value="[2 to 7]" onChange={onChange} />);
      fireEvent.change(handles()[1], { target: { value: "10" } });
      expect(onChange).toHaveBeenCalledWith(">= 2");
   });

   it("reverts when both handles are at the ends", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(<GivenInput given={given} value=">= 2" onChange={onChange} />);
      fireEvent.change(handles()[0], { target: { value: "0" } });
      expect(onChange).toHaveBeenCalledWith(null);
   });
});

// Bun runs it; its typings do not declare it.
const advance = (ms: number) =>
   (
      jest as unknown as { advanceTimersByTime(ms: number): void }
   ).advanceTimersByTime(ms);

/** A host that feeds each commit back in as `value`, the way a dashboard does. */
function Host({
   given,
   initial,
   onChange,
}: {
   given: Given;
   initial: GivenValue | undefined;
   onChange: (next: GivenValue) => void;
}) {
   const [value, setValue] = useState<GivenValue | undefined>(initial);
   return (
      <GivenInput
         given={given}
         value={value}
         onChange={(next) => {
            onChange(next);
            setValue(next);
         }}
      />
   );
}

describe("GivenInput: typing commits once the field settles", () => {
   beforeEach(() => {
      jest.useFakeTimers();
   });
   afterEach(() => {
      jest.useRealTimers();
      cleanup();
   });

   const text: Given = { name: "brand", type: "filter<string>" };
   const type = (input: HTMLElement, value: string) => {
      fireEvent.focus(input);
      fireEvent.change(input, { target: { value } });
   };

   it("sends one change for a burst of keystrokes, after the burst", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(<Host given={text} initial={undefined} onChange={onChange} />);
      const input = screen.getByLabelText("brand") as HTMLInputElement;
      for (const value of ["F", "Fo", "For", "Ford"]) {
         type(input, value);
         act(() => advance(GIVEN_SETTLE_MS - 1));
      }
      expect(onChange).toHaveBeenCalledTimes(0);
      act(() => advance(1));
      expect(onChange).toHaveBeenCalledTimes(1);
      expect(onChange).toHaveBeenCalledWith("Ford");
      act(() => advance(GIVEN_SETTLE_MS * 3));
      expect(onChange).toHaveBeenCalledTimes(1);
   });

   it("commits on Enter without waiting", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(<Host given={text} initial={undefined} onChange={onChange} />);
      const input = screen.getByLabelText("brand");
      type(input, "Ford");
      fireEvent.keyDown(input, { key: "Enter" });
      expect(onChange).toHaveBeenCalledTimes(1);
      expect(onChange).toHaveBeenCalledWith("Ford");
      act(() => advance(GIVEN_SETTLE_MS * 3));
      expect(onChange).toHaveBeenCalledTimes(1);
   });

   it("commits a draft that settled mid-composition once the composition ends", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(<Host given={text} initial={undefined} onChange={onChange} />);
      const input = screen.getByLabelText("brand");
      fireEvent.focus(input);
      fireEvent.compositionStart(input);
      fireEvent.change(input, { target: { value: "日本" } });
      act(() => advance(GIVEN_SETTLE_MS * 2));
      expect(onChange).toHaveBeenCalledTimes(0);
      fireEvent.compositionEnd(input);
      act(() => advance(GIVEN_SETTLE_MS));
      expect(onChange).toHaveBeenCalledTimes(1);
      expect(onChange).toHaveBeenCalledWith("日本");
   });

   it("commits a pending draft when the field unmounts", () => {
      const onChange = mock((_next: GivenValue) => {});
      const view = render(
         <Host given={text} initial={undefined} onChange={onChange} />,
      );
      type(screen.getByLabelText("brand"), "Ford");
      view.unmount();
      expect(onChange).toHaveBeenCalledTimes(1);
      expect(onChange).toHaveBeenCalledWith("Ford");
   });

   it("follows the host while focused when nothing has been typed", () => {
      const onChange = mock((_next: GivenValue) => {});
      const view = render(
         <GivenInput given={text} value="East" onChange={onChange} />,
      );
      const input = screen.getByLabelText("brand") as HTMLInputElement;
      fireEvent.focus(input);
      view.rerender(
         <GivenInput given={text} value="West" onChange={onChange} />,
      );
      expect(input.value).toBe("West");
      fireEvent.blur(input);
      expect(onChange).toHaveBeenCalledTimes(0);
   });

   it("reverts an emptied number once, and an untouched blur sends nothing more", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(
         <Host
            given={{ name: "n", type: "number" }}
            initial={5}
            onChange={onChange}
         />,
      );
      const input = screen.getByLabelText("n");
      type(input, "");
      fireEvent.blur(input);
      fireEvent.focus(input);
      fireEvent.blur(input);
      fireEvent.focus(input);
      fireEvent.keyDown(input, { key: "Enter" });
      act(() => advance(GIVEN_SETTLE_MS * 3));
      expect(onChange.mock.calls.map((c) => c[0])).toEqual([null]);
   });

   it("keeps a backspace typed while the host still shows the older commit", () => {
      const onChange = mock((_next: GivenValue) => {});
      const view = render(
         <GivenInput given={text} value="ab" onChange={onChange} />,
      );
      const input = screen.getByLabelText("brand") as HTMLInputElement;
      type(input, "abc");
      act(() => advance(GIVEN_SETTLE_MS));
      expect(onChange).toHaveBeenCalledWith("abc");
      // The host has not adopted "abc" yet when the reader backspaces.
      fireEvent.change(input, { target: { value: "ab" } });
      view.rerender(
         <GivenInput given={text} value="abc" onChange={onChange} />,
      );
      expect(input.value).toBe("ab");
      act(() => advance(GIVEN_SETTLE_MS));
      expect(onChange).toHaveBeenLastCalledWith("ab");
   });

   it("does not send a settled draft again when the control unmounts before the host echoes it", () => {
      const onChange = mock((_next: GivenValue) => {});
      const view = render(
         <GivenInput given={text} value="ab" onChange={onChange} />,
      );
      type(screen.getByLabelText("brand"), "abc");
      act(() => advance(GIVEN_SETTLE_MS));
      view.unmount();
      expect(onChange).toHaveBeenCalledTimes(1);
   });

   it("commits a backspace back to the stale committed value when the host echo is late", () => {
      const onChange = mock((_next: GivenValue) => {});
      const view = render(
         <GivenInput given={text} value="ab" onChange={onChange} />,
      );
      const input = screen.getByLabelText("brand") as HTMLInputElement;
      fireEvent.focus(input);
      type(input, "abc");
      act(() => advance(GIVEN_SETTLE_MS));
      fireEvent.change(input, { target: { value: "ab" } });
      fireEvent.blur(input);
      expect(onChange).toHaveBeenLastCalledWith("ab");
      view.rerender(
         <GivenInput given={text} value="abc" onChange={onChange} />,
      );
      view.rerender(<GivenInput given={text} value="ab" onChange={onChange} />);
      expect(input.value).toBe("ab");
      expect(onChange).toHaveBeenCalledTimes(2);
   });

   it("sends an explicit empty value when an unset field is typed in and emptied", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(<Host given={text} initial={undefined} onChange={onChange} />);
      const input = screen.getByLabelText("brand");
      fireEvent.focus(input);
      fireEvent.blur(input);
      expect(onChange).toHaveBeenCalledTimes(0);
      type(input, "x");
      type(input, "");
      act(() => advance(GIVEN_SETTLE_MS));
      expect(onChange).toHaveBeenCalledTimes(1);
      expect(onChange).toHaveBeenCalledWith("");
   });

   it("does not send the draft after a clear that swaps the control", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(
         <Host
            given={{
               name: "n",
               type: "filter<number>",
               rangeMin: 0,
               rangeMax: 10,
            }}
            initial="!= 3"
            onChange={onChange}
         />,
      );
      const input = screen.getByRole("textbox");
      type(input, "!= 4");
      fireEvent.click(clearButtons()[0]);
      expect(onChange.mock.calls.map((c) => c[0])).toEqual([null]);
   });

   it("commits on blur without waiting", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(<Host given={text} initial={undefined} onChange={onChange} />);
      const input = screen.getByLabelText("brand");
      type(input, "Ford");
      fireEvent.blur(input);
      expect(onChange).toHaveBeenCalledTimes(1);
      expect(onChange).toHaveBeenCalledWith("Ford");
      act(() => advance(GIVEN_SETTLE_MS * 3));
      expect(onChange).toHaveBeenCalledTimes(1);
   });

   it("does not overwrite typed text when the value changes under a focused field", () => {
      const view = render(
         <GivenInput given={text} value={undefined} onChange={() => {}} />,
      );
      const input = screen.getByLabelText("brand") as HTMLInputElement;
      type(input, "Fordo");
      // The URL echoing back an earlier keystroke.
      view.rerender(
         <GivenInput given={text} value="Ford" onChange={() => {}} />,
      );
      expect(input.value).toBe("Fordo");
   });

   it("shows a new value once the field is no longer focused", () => {
      const view = render(
         <GivenInput given={text} value="Ford" onChange={() => {}} />,
      );
      const input = screen.getByLabelText("brand") as HTMLInputElement;
      view.rerender(
         <GivenInput given={text} value="Audi" onChange={() => {}} />,
      );
      expect(input.value).toBe("Audi");
   });

   it("never commits on mount, for an unset filter given", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(<GivenInput given={text} value={undefined} onChange={onChange} />);
      act(() => advance(GIVEN_SETTLE_MS * 3));
      expect(onChange).toHaveBeenCalledTimes(0);
   });

   it("clears without sending the half-typed text first", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(<Host given={text} initial="Audi" onChange={onChange} />);
      const input = screen.getByLabelText("brand") as HTMLInputElement;
      type(input, "Ford");
      fireEvent.click(clearButtons()[0]);
      fireEvent.blur(input);
      act(() => advance(GIVEN_SETTLE_MS * 3));
      expect(onChange).toHaveBeenCalledTimes(1);
      expect(onChange.mock.calls[0][0]).toBeNull();
      expect(input.value).toBe("");
   });

   it("sends one change for a burst typed into a number field", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(
         <Host
            given={{ name: "n", type: "number" }}
            initial={undefined}
            onChange={onChange}
         />,
      );
      const input = screen.getByLabelText("n");
      for (const value of ["1", "12", "123"]) {
         type(input, value);
         act(() => advance(100));
      }
      expect(onChange).toHaveBeenCalledTimes(0);
      act(() => advance(GIVEN_SETTLE_MS));
      expect(onChange).toHaveBeenCalledTimes(1);
      expect(onChange).toHaveBeenCalledWith(123);
   });
});

describe("GivenInput: a date typed into the field", () => {
   beforeEach(() => {
      jest.useFakeTimers();
   });
   afterEach(() => {
      jest.useRealTimers();
      cleanup();
   });

   it("commits once it settles, not for each edit", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(
         <Host
            given={{ name: "d", type: "date" }}
            initial={undefined}
            onChange={onChange}
         />,
      );
      const input = screen.getByRole("textbox") as HTMLInputElement;
      fireEvent.focus(input);
      fireEvent.change(input, { target: { value: "01/15/2024" } });
      fireEvent.change(input, { target: { value: "01/16/2024" } });
      expect(onChange).toHaveBeenCalledTimes(0);
      act(() => advance(GIVEN_SETTLE_MS));
      expect(onChange).toHaveBeenCalledTimes(1);
      expect((onChange.mock.calls[0][0] as Date).toISOString()).toBe(
         "2024-01-16T00:00:00.000Z",
      );
      // The committed day is UTC and the typed one is local, equal days that
      // are different instants outside UTC: blurring must not send it again.
      fireEvent.blur(input);
      expect(onChange).toHaveBeenCalledTimes(1);
   });

   it("commits at once when the field is not focused, as a calendar pick is", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(
         <Host
            given={{ name: "d", type: "date" }}
            initial={undefined}
            onChange={onChange}
         />,
      );
      const input = screen.getByRole("textbox") as HTMLInputElement;
      fireEvent.change(input, { target: { value: "01/15/2024" } });
      expect(onChange).toHaveBeenCalledTimes(1);
   });

   it("keeps focus on the field when the clear button is pressed", () => {
      render(
         <Host
            given={{ name: "d", type: "date" }}
            initial={new Date("2024-01-16T00:00:00Z")}
            onChange={() => {}}
         />,
      );
      const clear = screen.getByRole("button", { name: "Clear" });
      expect(fireEvent.mouseDown(clear)).toBe(false);
   });

   it("sends one change for a custom range edited in a burst", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(
         <Host
            given={{ name: "p", type: "filter<timestamp>" }}
            initial="2024-01-01 to 2024-02-01"
            onChange={onChange}
         />,
      );
      const to = screen.getByLabelText("To") as HTMLInputElement;
      fireEvent.focus(to);
      fireEvent.change(to, { target: { value: "01/15/2024" } });
      fireEvent.change(to, { target: { value: "01/20/2024" } });
      expect(onChange).toHaveBeenCalledTimes(0);
      act(() => advance(GIVEN_SETTLE_MS));
      expect(onChange).toHaveBeenCalledTimes(1);
   });
});

describe("GivenInput: a slider commits on release, not on every move", () => {
   afterEach(cleanup);

   it("sends nothing while the thumb is dragged and one change on release", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(
         <GivenInput
            given={{ name: "n", type: "number", rangeMin: 0, rangeMax: 10 }}
            value={2}
            onChange={onChange}
         />,
      );
      const root = document.querySelector(".MuiSlider-root") as HTMLElement;
      root.getBoundingClientRect = () =>
         ({
            left: 0,
            width: 100,
            top: 0,
            height: 10,
            right: 100,
            bottom: 10,
         }) as DOMRect;
      fireEvent.mouseDown(root, { clientX: 30, button: 0 });
      fireEvent.mouseMove(document, { clientX: 50, buttons: 1 });
      fireEvent.mouseMove(document, { clientX: 70, buttons: 1 });
      expect(onChange).toHaveBeenCalledTimes(0);
      fireEvent.mouseUp(document, { clientX: 70, buttons: 1 });
      expect(onChange).toHaveBeenCalledTimes(1);
      expect(onChange).toHaveBeenCalledWith(7);
   });

   it("sends nothing for a press that moves nothing", () => {
      const onChange = mock((_next: GivenValue) => {});
      render(
         <GivenInput
            given={{ name: "n", type: "number", rangeMin: 0, rangeMax: 10 }}
            value={undefined}
            onChange={onChange}
         />,
      );
      const root = document.querySelector(".MuiSlider-root") as HTMLElement;
      root.getBoundingClientRect = () =>
         ({
            left: 0,
            width: 100,
            top: 0,
            height: 10,
            right: 100,
            bottom: 10,
         }) as DOMRect;
      fireEvent.mouseDown(root, { clientX: 0, button: 0 });
      fireEvent.mouseUp(document, { clientX: 0, buttons: 1 });
      expect(onChange).toHaveBeenCalledTimes(0);
   });
});
