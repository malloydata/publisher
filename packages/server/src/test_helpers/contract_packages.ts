// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Packages for the input contract's tests: each takes columns off a table in
 * another way, over the same two tables of a `warehouse` connection. A case
 * is one place a column can go missing from a compiled model, or one kind of
 * thing that makes SQL from what is left.
 */

export interface ContractPackage {
   name: string;
   files: Record<string, string>;
   /** The columns no compiled model holds, by table. */
   unwatched: { orders?: string[]; customers?: string[] };
   /**
    * What its answers are refused with before any column goes, by the error's
    * name with how many. None when absent.
    */
   refused?: Record<string, number>;
   /** Callers to ask as, beside one with no givens. */
   callers?: Record<string, unknown>[];
}

const CUSTOMERS = `source: customers is warehouse.table('customers') extend {
   accept: id, name, region
   primary_key: id
}
`;

export const CONTRACT_PACKAGES: ContractPackage[] = [
   {
      name: "accept, except and rename where the table is named",
      files: {
         "m.malloy": `${CUSTOMERS}
source: orders is warehouse.table('orders') extend {
   except: ssn, note, cost
   rename: area is region
   primary_key: id
   join_one: customers on customer_id = customers.id
   where: amount > 0
   measure:
      n is count()
      total is amount.sum()
      buyers is count(customer_id)
      by_customer is customers.count()
   dimension:
      big is amount > 15
      city is addr.city
   view: by_area is {
      group_by: area
      aggregate: n, total
      nest: buyers_of is {
         group_by: customers.name
         aggregate: n
         order_by: name
         limit: 2
      }
      order_by: area
   }
   view: everything is { select: *; order_by: id }
   view: searched is { index: * }
   view: shares is {
      group_by: area
      aggregate: share is n / all(n)
      calculate: place is rank()
      order_by: area
   }
   view: per_tag is { group_by: tag is tags.each; aggregate: n, total; order_by: tag }
   view: staged is { group_by: area, big; aggregate: n } -> { group_by: area; aggregate: k is n.sum(); order_by: area }
}
query: named is orders -> by_area
source: derived is orders -> {
   group_by: area, customers.region
   aggregate: total
} extend {
   measure: grand is total.sum()
}
`,
      },
      unwatched: {
         orders: ["ssn", "note", "cost"],
         customers: ["org_id", "phone", "secret"],
      },
   },
   {
      name: "joined tables written inside the source",
      files: {
         "m.malloy": `source: customers is warehouse.table('customers') extend {
   except: secret, org_id
   primary_key: id
   join_many: orders is warehouse.table('orders') extend {
      except: ssn, note
      measure: spend is amount.sum()
   } on orders.customer_id = id
   join_cross: every is warehouse.table('orders') extend { accept: id }
   measure:
      n is count()
      spent is orders.amount.sum()
      pairs is every.count()
   view: by_name is { group_by: name; aggregate: n, spent, orders.spend; order_by: name }
}
`,
      },
      unwatched: { orders: ["ssn", "note"], customers: ["secret", "org_id"] },
   },
   {
      name: "a base that is named keeps what an extension takes off",
      files: {
         "m.malloy": `source: raw is warehouse.table('orders') extend { except: note }
source: slim is raw extend { except: ssn; measure: n is count() }
source: people is warehouse.table('customers')
source: few is people extend { accept: id, name }
`,
      },
      unwatched: { orders: ["note"], customers: [] },
   },
   {
      name: "a column taken off after the source used it",
      files: {
         "m.malloy": `source: orders is warehouse.table('orders') extend {
   dimension: tail is concat(ssn, '!')
   measure: costs is cost.sum()
   primary_key: id
} extend {
   except: ssn, cost, note
   measure: n is count()
}
`,
      },
      unwatched: { orders: ["ssn", "cost", "note"] },
      // The queries of what was taken off, which no query can read.
      refused: { Error: 4 },
   },
   {
      name: "a column taken off after the source filtered on it",
      files: {
         "m.malloy": `source: orders is warehouse.table('orders') extend {
   where: note != 'none'
} extend {
   except: note
   measure: n is count()
}
source: customers is warehouse.table('customers') extend { except: secret }
`,
      },
      unwatched: { orders: ["note"], customers: ["secret"] },
      // Every query of `orders`: its filter reads what was taken off.
      refused: { Error: 14, AccessDeniedError: 10 },
   },
   {
      name: "an include block",
      files: {
         "m.malloy": `##! experimental.access_modifiers
source: orders is warehouse.table('orders') include {
   public: id, region, amount
   internal: org_id
   private: cost
   except: ssn, note
} extend {
   measure: n is count(), margin is cost.sum()
   view: by_region is { group_by: region; aggregate: n, margin; order_by: region }
}
`,
      },
      unwatched: { orders: ["ssn", "note"] },
   },
   {
      name: "a declared type",
      files: {
         "m.malloy": `##! experimental.virtual_source
type: order_row is { id :: number, region :: string }
source: orders is warehouse.table('orders')::order_row extend { measure: n is count() }
source: people is warehouse.table('customers') extend { except: secret }
`,
      },
      unwatched: { orders: [], customers: ["secret"] },
   },
   {
      name: "imports, a curated surface, a notebook and a report",
      files: {
         "parts/base.malloy": `source: base_orders is warehouse.table('orders') extend { except: ssn, note }
source: unused is warehouse.table('customers') extend { except: secret }
`,
         "shop.malloy": `import { base_orders } from "parts/base.malloy"
source: orders is base_orders extend {
   except: cost
   measure: n is count()
   view: by_region is { group_by: region; aggregate: n; order_by: region }
}
`,
         "index.malloy": `import { orders } from "shop.malloy"
export { orders }
`,
         "board.malloy": `## artifact { layout="grid" tiles=["orders -> by_region"] }
import { orders } from "shop.malloy"
`,
         "book.malloynb": `>>>markdown
# Orders
>>>malloy
import { orders } from "shop.malloy"
>>>malloy
run: orders -> by_region
>>>malloy
run: warehouse.table('customers') extend { accept: id, name, region, org_id, phone } -> { group_by: name; order_by: name }
`,
      },
      unwatched: { orders: ["ssn", "note"], customers: ["secret"] },
      // The file off the surface, and the notebook's query of a table.
      refused: { OffSurfaceError: 61, NotQueryableError: 1 },
   },
   {
      name: "a composite source",
      files: {
         "m.malloy": `##! experimental.composite_sources
source: orders is compose(
   warehouse.table('orders') extend { accept: id, region, amount },
   warehouse.table('orders') extend { except: ssn, note }
) extend {
   measure: n is count(), total is amount.sum(), costs is cost.sum()
   view: cheap is { group_by: region; aggregate: n, total; order_by: region }
   view: dear is { group_by: region; aggregate: n, costs; order_by: region }
}
source: from_member is orders -> { group_by: region; aggregate: costs }
`,
      },
      unwatched: { orders: ["ssn", "note"] },
      // A cross join of the composite to itself.
      refused: { QueryCompileError: 1 },
   },
   {
      name: "a raw SQL expression names a column taken off",
      files: {
         "m.malloy": `##! experimental.sql_functions
source: orders is warehouse.table('orders') extend {
   except: ssn, note
   dimension: tail is sql_string("upper(ssn)")
   measure: n is count()
   view: by_tail is { group_by: tail; aggregate: n; order_by: tail }
}
source: customers is warehouse.table('customers') extend { except: secret }
`,
      },
      unwatched: { orders: [], customers: ["secret"] },
   },
   {
      name: "a raw SQL expression names a column of the source that joins it",
      files: {
         "m.malloy": `##! experimental.sql_functions
source: orders is warehouse.table('orders') extend {
   except: ssn, note
   dimension: dialled is sql_string("concat(phone, '')")
   measure: n is count()
}
source: customers is warehouse.table('customers') extend {
   except: phone
   join_many: orders on orders.customer_id = id
   view: by_dialled is { group_by: orders.dialled; aggregate: orders.n; order_by: dialled }
}
`,
      },
      unwatched: { orders: [], customers: [] },
      // The expression from `orders` itself, which has no such column.
      refused: { Error: 3 },
   },
   {
      name: "SQL text with a source embedded",
      files: {
         "m.malloy": `source: orders is warehouse.table('orders') extend { except: ssn, note }
source: embedded is warehouse.sql("""
   SELECT region, count(*) AS n FROM (%{ orders -> { select: id, region } }) GROUP BY region
""")
`,
         "other.malloy": `source: customers is warehouse.table('customers') extend { except: secret }
`,
      },
      unwatched: { orders: [], customers: ["secret"] },
   },
   {
      name: "access rules, own and inherited",
      callers: [
         { ROLES: ["admin"], ORGS: ["o1"] },
         { ROLES: ["other"], ORGS: ["o2"] },
         { ROLES: [], ORGS: [] },
      ],
      files: {
         "m.malloy": `##! experimental.givens
#(secure)
given: ROLES :: string[]
#(secure)
given: ORGS :: string[]

#(authorize) 'admin' in $ROLES
source: locked is warehouse.table('orders') extend {
   except: ssn, note
   measure: n is count()
}
#(access_filter) org_id in $ORGS
source: scoped is warehouse.table('orders') extend {
   except: ssn, note, cost
   measure: n is count()
   view: by_region is { group_by: region; aggregate: n; order_by: region }
}
source: narrowed is scoped extend { except: org_id }
source: rolled is scoped -> { group_by: region; aggregate: n }
source: people is warehouse.table('customers') extend {
   except: secret, phone
   join_many: scoped on scoped.customer_id = id
   measure: n is count()
}
`,
      },
      unwatched: { orders: ["ssn", "note"], customers: ["secret", "phone"] },
      // The callers the rules keep out, and the text compiled as the file.
      refused: { AccessDeniedError: 208, Error: 1 },
   },
   {
      name: "stored sources, a view, a query and rollups",
      files: {
         "m.malloy": `##! experimental { persistence }
${CUSTOMERS}
source: orders is warehouse.table('orders') extend {
   except: ssn, note
   join_one: customers on customer_id = customers.id
   #(rollup) grain=["region"]
   measure: total is amount.sum()
   measure: n is count()
   #(materialize)
   view: by_day is { group_by: ordered_on; aggregate: n }
}
#(materialize)
source: copied is orders extend { dimension: twice is amount * 2 }
#(materialize)
source: grouped is orders -> { group_by: region; aggregate: n, total }
#(materialize)
source: chained is grouped -> { aggregate: most is n.max() }
#(materialize)
query: asked is orders -> { group_by: who is customers.name; aggregate: total }
`,
      },
      unwatched: {
         orders: ["ssn", "note"],
         customers: ["org_id", "phone", "secret"],
      },
   },
];
