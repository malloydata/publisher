<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Questions worth asking this data

Eight questions a curious person might ask of the FeederWatch package, each with an answer that holds up. Every
number below was produced by the Malloy query shown, run through Publisher against `index.malloy`, and checked a
second way: the same number recomputed in plain DuckDB SQL straight from the Parquet files, with no model in between.

Two terms come up throughout:

- A **checklist** is one two-day count at one site. More checklists find more birds, so the fair comparisons below
  are per checklist, or as a share of checklists.
- A **season** is named by the year it starts: season 2020 is November 2020 to April 2021.

Paste a query into `execute_query` (model `index.malloy`) or the Publisher console to run it.

## 1. Was there a winter the finches came south?

**Yes: 2020-21.** Pine Siskins were counted 444,515 times that season, against 53,209 in 2022-23. They were on 18.4%
of checklists (46,528 of 253,167) in 2020-21 and 3.6% (8,945 of 249,604) in 2022-23, so this is not just more
people counting. Common Redpolls swung even harder: 6.1% of checklists in 2020-21, 0.9% in 2022-23.

```malloy
run: observations -> {
  where: species.common_name = 'Pine Siskin' | 'Common Redpoll'
  group_by: species.common_name, season
  aggregate: birds_counted, checklist_count
  order_by: common_name, season
}
```

The share of checklists divides each season's species checklists by all checklists that season
(`run: observations -> { group_by: season; aggregate: checklist_count }`).

Caveat: four seasons show the swing, not its cause. The usual explanation, a failed seed crop in the boreal forest,
is not in this data.

## 2. Do Evening Grosbeaks really come every other year?

**In these four seasons, yes.** 86,602 birds in 2020-21, 33,692 in 2021-22, 102,089 in 2022-23 and 31,267 in
2023-24: high, low, high, low. The share of checklists follows the same pattern: 2.6%, 1.2%, 3.2%, 1.1%.

```malloy
run: observations -> {
  where: species.common_name = 'Evening Grosbeak'
  group_by: season
  aggregate: birds_counted, checklist_count
  order_by: season
}
```

Caveat: four seasons is two cycles. Calling it a rule needs the longer record (`scripts/fetch.sh --all`).

## 3. What is the commonest bird at a feeder?

**The Dark-eyed Junco.** It is on 641,523 of 971,180 checklists (66%) and is also the most counted bird, 3,748,262
in all, counting its subspecies such as "Oregon" with it. The House Sparrow is the second most counted (3,316,550)
but is on only 394,058 checklists (41%): fewer yards, bigger flocks.

```malloy
run: observations extend {
  join_one: full_species is species on full_species.species_code = species.species_level_code
} -> {
  where: species.species_level_code is not null
  group_by: species_name is full_species.common_name
  aggregate: checklist_count, birds_counted
  order_by: birds_counted desc
  limit: 5
}
```

Caveat: grouping by `species.common_name` instead puts each junco subspecies on its own row, and the plain "Dark-eyed
Junco" row then shows 625,475 checklists.

## 4. Do yards with cats see fewer birds?

**No. They see slightly more.** A checklist at a site whose participant reported cats recorded 11.40 species and
42.0 birds on average, against 11.27 species and 40.0 birds where they reported none. The gap holds inside every
housing density, from rural (12.06 against 11.58 species) to urban (9.17 against 8.51).

```malloy
run: observations -> {
  group_by: checklist_id, cats is sites.has_cats, housing is sites.housing_density_label
  aggregate: species_here is species_richness, birds_here is birds_counted
} -> {
  group_by: housing, cats
  aggregate: checklists is count(), avg_species is species_here.avg(), avg_birds is birds_here.avg()
  order_by: housing, cats
}
```

Caveat: this shows what goes together, not what causes what. Cats are reported "in the count area", which may say
more about the yard than about the cat. About a fifth of checklists have no site description and are in the empty
group. Watch for this trap if you rewrite the query: in Malloy, `not sites.has_cats` is true when the answer is blank,
so use `sites.has_cats = false` to mean "no cats".

## 5. Are feeders busier when there is snow on the ground?

**Busier, but less varied.** A checklist with no snow counted 38.7 birds of 11.8 species on average. With over 15 cm
of snow it counted 45.3 birds of only 9.5 species. The same holds within Ontario alone (34.0 birds with no snow,
44.0 over 15 cm), so it is not just that snowy places differ from snowless ones.

```malloy
run: observations -> {
  group_by: checklist_id, snow is snow_depth_cm_at_least
  aggregate: species_here is species_richness, birds_here is birds_counted
} -> {
  group_by: snow
  aggregate: checklists is count(), avg_species is species_here.avg(), avg_birds is birds_here.avg()
  order_by: snow
}
```

Snow depth is a bucket code (0 none, 0.001 under 5 cm, 5 for 5 to 15 cm, 15.001 over 15 cm), so the buckets are
compared and never averaged.

Caveat: 82,726 checklists left snow depth blank.

## 6. Do rural yards get more kinds of birds than city ones?

**Yes, by about three species a count.** Rural/suburban checklists recorded 12.0 species on average and urban ones
8.9. Rural yards also counted the most birds, 50.1 a checklist against 31.2 in town.

```malloy
run: observations -> {
  group_by: checklist_id, housing is sites.housing_density_label
  aggregate: species_here is species_richness, birds_here is birds_counted
} -> {
  group_by: housing
  aggregate: checklists is count(), avg_species is species_here.avg(), avg_birds is birds_here.avg()
  order_by: housing
}
```

Caveat: housing density is the participant's own description, and only 60,315 checklists are urban.

## 7. Is the Carolina Wren being reported further north?

**Not in these four seasons.** The average latitude of the checklists that reported it slipped south, from 38.42° in
2020-21 to 38.01° in 2023-24. Among sites north of 42°, the share that reported it fell from 18.7% (1,539 of 8,242)
to 17.0% (1,324 of 7,784).

```malloy
run: observations -> {
  where: latitude > 42
  group_by: season
  aggregate:
    wren_sites is site_count { where: species.common_name = 'Carolina Wren' }
    sites is site_count
    share is site_count { where: species.common_name = 'Carolina Wren' } / site_count
  order_by: season
}
```

The average latitude is `latitude.avg()` with `where: species.common_name = 'Carolina Wren'`, grouped by season.

Caveat: the wren's northward spread is measured over decades. Four seasons cannot show it, and a hard winter can push
it back for a few years.

## 8. Are there birds only one yard ever reported?

**Yes, 40 of them.** Of 394 full species, 40 were reported at exactly one site in four seasons, and 97 at five sites or
fewer. Some are a local population one participant watches all winter: the White-rumped Shama, at one Hawaii site on
75 checklists. Others are one-off visitors or escapes, such as a Great Tit in Wisconsin.

```malloy
run: observations -> {
  where: species.species_level_code is not null
  group_by: species.species_level_code
  aggregate:
    name is species.common_name.min()
    sites is site_count
    checklists is checklist_count
    where_seen is state_province.max()
  order_by: sites, checklists desc
  limit: 45
}
```

Caveat: a site is usually someone's home, so the answer names the state, never the coordinates.

## Checked and dropped

- **Do feeders get busier through the winter?** Birds per checklist rise from 34.0 in November to 44.8 in January and
  fall to 35.9 in April. True, but it mostly restates the snow answer, so it is folded into question 5.
