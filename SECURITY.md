# Security policy

## Reporting a vulnerability

Report it privately, through GitHub's private vulnerability reporting: open this repository's **Security** tab and choose **Report a vulnerability**. The report reaches the maintainers alone and becomes a draft security advisory that you can follow and comment on.

Please do not open a public issue, a pull request or a discussion for it, and do not describe it in one. This repository is public, and every published version a defect is in stays installable until a release carries its fix.

Include what you can: the version or commit, the features built (`sqlite`, `remote`, `mysql`), the door the input reaches (the wallet call, the storage method, the Monitor task or the provider's answer), what you expected and what happened, and a minimal witness if you have one.

## What counts

A defect that someone else's input can reach, where that someone is anyone who can hand this crate bytes or text: a transaction or a BEEF handed to a wallet, a chain provider's or a broadcaster's answer, an overlay answer, a remote store's response, a sync chunk, a certificate. In particular:

- **Money, keys or stored data lost:** a coin credited, offered or spent wrongly; a payment lost or sent twice; a key or a row disclosed; a store left unable to open.
- **A wrong verdict:** a proof, a BEEF, a signature or a certificate accepted where it should be refused, or a transaction's state recorded as something the chain does not show.
- **A panic on input.**
- **Unbounded work or memory from a small input**, where this crate claims a bound.

Out of scope: a difference from the reference wallet toolbox that `CHANGELOG.md` names; a defect in a dependency (report it to that project; tell us too if this crate's use of it makes it reachable); behaviour that needs the caller's own edit of the store's file, with no outside input involved (report it as an ordinary issue).

## Audits

This crate has had no third-party security audit.

## Which versions get a fix

A fix is made on the `beta` line first and is released in the next version cut from it. The stable line (`main`) takes a patch only for an emergency; `RELEASING.md` says how the two lines work. Each advisory on the Security tab names the versions it affects and the versions that carry its fix.

## What happens after a report

1. The maintainers answer in the draft advisory and say whether the report is in scope.
2. The fix is prepared privately. Nothing of the defect is written in an issue, a commit message or a release note before a release carries the fix.
3. The advisory is published on this repository's Security tab with that release, and names the reporter if they wish.
