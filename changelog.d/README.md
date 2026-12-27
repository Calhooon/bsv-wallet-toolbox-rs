# The changelog between releases

Between releases an entry of the changelog is a file of its own in this folder:

    changelog.d/<YYYYMMDDTHHMMSSZ>-<slug>.md

The stamp is the UTC time the entry is written and the slug is lower-case words
joined by `-`; `tools/changelog name <slug>` prints the path. The file's first
line is the section the entry belongs to (`### Changed`, `### Fixed`,
`### Hosts`, `### Added`, `### Changed, breaking`), then a blank line, then the
entry as it reads in that section: a `- ` bullet and what hangs under it. One
entry a file. A change adds that one file and never edits `CHANGELOG.md`.

`tools/changelog check` holds the form (the `checks` job runs it on every
change), `tools/changelog assemble` prints the section as it would stand, and
the release's pull request runs `tools/changelog fold <version> <date>`, which
writes the entries under the version's heading and empties this folder
(`RELEASING.md`, step 3).

Two files here are not entries. This page stays after a fold. `carried.md`,
while it exists, is what `[Unreleased]` held on the day this folder began: the
fold writes it last and whole, and removes it.
