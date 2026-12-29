# Before making a repository public

A clean working tree alone cannot establish that a repository is safe to publish. Review the [effects of changing visibility](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/managing-repository-settings/setting-repository-visibility) before changing settings.

## Review the existing repository

- [ ] Check **Settings > Actions > Runners**. Disconnect personal machines and remove access to any shared self-hosted runner groups before going public. Use the local [catalog command](environments.md#3-validate-a-real-catalog-without-changing-data) and GitHub-hosted CI instead. See [GitHub runner security guidance](https://docs.github.com/en/actions/reference/security/secure-use#hardening-for-self-hosted-runners).
- [ ] Review **Actions** logs, job summaries, annotations, uploaded artifacts and caches. Check past deployment jobs as well as current CI. Review issues, pull requests, attachments, releases, wiki content and any published packages.
- [ ] Review all branches, tags, historical changes and commit author and committer addresses. Check for personal emails, real records, hostnames, credentials, screenshots and private business names. Changing your Git email affects future commits only.
- [ ] Revoke or rotate any exposed secrets first, including credentials shared outside Git. Review Actions secrets, variables, connected applications and deploy keys. Remove obsolete credentials. Follow [GitHub's sensitive data guidance](https://docs.github.com/en/authentication/keeping-your-account-and-data-secure/removing-sensitive-data-from-a-repository) if a secret was committed.
- [ ] Confirm permission to redistribute included content, especially third-party files, before choosing a license. Protect the default branch, review workflow changes, and enable secret scanning and push protection where available.

## Check the files you intend to share

Run these commands in PowerShell. Review filenames locally. Avoid posting the output of private configuration commands.

```powershell
git status --short
git ls-files -- .env .env.uat .env.prod .airflow-auth data runtime
git check-ignore .env .env.uat .env.prod .airflow-auth/passwords.json data/warehouse.duckdb
```

The second command should print nothing. The last should list every example private path. Track only a blank template such as `.env.example`. Ignore rules do not remove earlier commits or protect files already tracked. Verify a fresh clone using the [tutorial](local-pipeline.md).

If preserving private project history matters, keep the original private and publish a separate reviewed snapshot with a new history. Exclude private workflows and machine-specific settings. Never copy the entire working directory or its Git metadata into a public repository.
