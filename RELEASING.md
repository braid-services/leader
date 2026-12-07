# Releasing

One module, `braid.services/leader`, released by a tag on main and its
notes in [CHANGES.md](CHANGES.md), as proc, actor, etcd and otel are. No
script: each step below is one command or one check.

Before 1.0, a release that breaks the API, the wire (`braid.leader.v1`) or
what a `Store` holds is a minor one (v0.N.0), and its notes say how to
move; one that breaks none of them is a patch (v0.N.M).

## Before the tag

1. **The notes.** CHANGES.md's section for the release, its heading the
   version and the date, says what broke and how to move, what was added,
   and what was fixed. Pushed to main first, so that the checks below run
   on the commit to tag.
2. **proc and actor are releases.** `go.mod` requires tagged versions, not
   commits of their main.
3. **The slow checks** pass on the commit to tag, each dispatched with
   `gh workflow run <file> --ref main`:
   - `model.yml`: TLC checks the abstract model, every witness is reached
     and every bug variant fails (its other job, the core's replay of fresh
     traces, ran on the push);
   - `nightly.yml`: the suite 25 times on 1, 2, 4 and 8 CPUs, FuzzCluster
     for 45 minutes, and `scripts/bugs.sh fuzz`, in which the corpus,
     replayed, or else the fuzzer within 45 minutes, finds each bug of the
     model's variants, and a shell that sends before its save is done,
     each in a job of its own;
   - `mutation.yml`: both mutation passes over the root package and the
     core, with no survivor unexplained.
4. **The import path is served.** From a clean module outside the
   repository, `GOPROXY=direct go list -m braid.services/leader@main`
   resolves, and `curl -fsS 'https://braid.services/leader?go-get=1'`
   answers with `<meta name="go-import" content="braid.services/leader git
   https://github.com/braid-services/leader">`.

## The tag

The commit tagged is the one the checks ran on, which each run's page
names; it is main's head, or a change landed meanwhile and the checks it
touches run again.

```sh
git fetch origin
git tag -a vX.Y.Z -m vX.Y.Z <commit>
git push origin vX.Y.Z
```

Never tag a version not meant to exist: the module proxy keeps every
version it has fetched, and deleting or moving the tag changes nothing
there. A release that was a mistake is retracted by the next one, with a
`retract` directive in `go.mod`.

## After the tag

- The GitHub release, with the notes:
  `gh release create vX.Y.Z --verify-tag --title vX.Y.Z --notes-file notes.md`
  (`--verify-tag`, or a tag missing from origin is made from main), the
  file holding CHANGES.md's section with its links made absolute
  (`https://github.com/braid-services/leader/blob/vX.Y.Z/docs/DESIGN.md`):
  a release page resolves a relative one under `/releases`.
- The proxy fetches it, after which pkg.go.dev lists it:
  `GOPROXY=https://proxy.golang.org go list -m braid.services/leader@vX.Y.Z`.
- The site, braid-services/site, gives the release: `src/modules.ts`'s
  `release` for leader names the version, in place of its `prerelease` at
  the first one, and its pages that say which version is out say so.
  Pushing its main publishes braid.services.
