window['select_target_options'] = {
    showWhenNoData: true
};

document.addEventListener('swac_select_target_selection_changed', async function (evt) {
    const source = evt.detail.requestor.getInputs()[0]?.name;
    const updatesElem = document.querySelector('#adm_schema_updates');
    updatesElem.replaceChildren();
    const presetsElem = document.querySelector('#adm_presets');
    presetsElem.hidden = !source;
    for (const child of presetsElem.children) {
        child.hidden = true;
    }
    setupCronMigration(source);
    if (!source) {
        return;
    }
    const url = '/' + source + '/smartdata/[iface]/[fromName]?storage=smartmonitoring';

    // Keep SWAC's asynchronous installation checks and actions scoped to one instance.
    const id = 'adm_presets_' + source;
    const existing = document.getElementById(id);
    if (existing) {
        existing.hidden = false;
        return;
    }
    const manager = document.createElement('div');
    manager.id = id;
    manager.setAttribute('swa', presetsElem.dataset.swa);
    presetsElem.append(manager);
    const targetSource = {
        url: url,
        interfaces: {
            get: ['GET', 'records'],
            list: ['GET', 'records'],
            defs: ['GET', 'collection'],
            cdefs: ['POST', 'collection'],
            create: ['POST', 'records'],
            update: ['PUT', 'records'],
            delete: ['DELETE', 'records']
        }
    };

    try {
        const { default: ViewHandler } = await import('/SWAC/swac/ViewHandler.js');
        class PresetHandler extends ViewHandler {
            async init(requestor) {
                await super.init(requestor);
                // PresetManager.init can choose the first global datasource.
                // Bind the selected instance before SWAC loads the preset sets.
                requestor.swac_comp.options.targetSource = targetSource;
                formatInstallErrors(requestor.swac_comp);
                return requestor;
            }
        }
        // SWAC emits this event after creating the preset's buttons and detail rows.
        document.addEventListener('swac_' + id + '_repeatedForSet', ({ detail }) => {
            if (detail.requestor === manager && detail.set.name === 'SmartDataJobs Base tables') {
                bindColumnUpdates(detail.repeateds[0], detail.set.collections, manager);
            }
        });
        await new PresetHandler().load(manager);
    } catch (error) {
        manager.remove();
        if (!manager.hidden) {
            updatesElem.append('PresetManager konnte nicht geladen werden: ' + error.message);
        }
    }
});

// SWAC concatenates collection errors into the modal HTML. Its record
// handlers parse the Response themselves, so leave those failures untouched.
function formatInstallErrors(component) {
    const run = component.unInstall.bind(component);
    component.unInstall = async (set, parts, mode) => {
        try {
            return await run(set, parts, mode);
        } catch (error) {
            if (mode !== 'install' || parts !== set.collections || !(error instanceof Response)) {
                throw error;
            }
            const body = await error.json().catch(() => null);
            const fields = [body?.errors, body?.exceptions, body?.error, body?.message];
            const messages = fields.map(field => [field].flat()
                .filter(value => typeof value === 'string' && value.trim()))
                .find(values => values.length);
            const text = messages?.join(' ') || `HTTP ${error.status} ${error.statusText}`.trim();
            const escaped = document.createElement('span');
            escaped.textContent = text;
            throw escaped.innerHTML;
        }
    };
}

async function getMissingAttributes(url, attributes) {
    const response = await fetch(url, { cache: 'no-store' });
    if (response.status === 404) {
        return null;
    }
    const schema = await response.json();
    if (!response.ok || !Array.isArray(schema.attributes)) {
        throw new Error(schema.errors?.join(' ') || `HTTP ${response.status}`);
    }

    const existing = new Set(schema.attributes.map(attribute => attribute.name));
    return attributes.filter(attribute => !existing.has(attribute.name));
}

function bindColumnUpdates(card, collections, manager) {
    const button = card.querySelector('.swac_presetmanager_update');
    const install = card.querySelector('.install');
    const uninstall = card.querySelector('.uninstall');
    const summary = document.createElement('p');
    summary.setAttribute('aria-live', 'polite');
    button.after(summary);
    button.removeAttribute('swac_lang');

    const tables = [];
    for (const link of card.querySelectorAll('.swac_presetmanager_partname')) {
        const collection = collections.find(item => item.fromName === link.textContent);
        if (!collection) {
            continue;
        }
        // SWAC writes its asynchronous reachability result into the original cell.
        const original = link.closest('tr').querySelector('.swac_presetmanager_partstate');
        const status = document.createElement('td');
        original.hidden = true;
        original.after(status);
        tables.push({ collection, status, url: new URL(link.href), missing: [] });
    }

    async function check(table) {
        const { collection, status, url } = table;
        table.missing = [];
        status.textContent = 'Wird geprüft …';
        try {
            const missing = await getMissingAttributes(url, collection.body.attributes);
            table.missing = missing ?? [];
            status.className = missing?.length ? 'uk-text-warning' : '';
            status.textContent = missing === null ? 'Tabelle fehlt'
                : missing.length ? 'Fehlende Spalten: ' + missing.map(a => a.name).join(', ')
                : 'Erreichbar';
            return true;
        } catch (error) {
            status.className = 'uk-text-danger';
            status.textContent = 'Prüfung fehlgeschlagen: ' + error.message;
            return false;
        }
    }

    async function refresh() {
        button.disabled = install.disabled = uninstall.disabled = true;
        const checked = await Promise.all(tables.map(check));
        const count = tables.reduce((sum, table) => sum + table.missing.length, 0);
        button.textContent = 'Aktualisieren (' + count + ')';
        button.disabled = count === 0;
        const failed = checked.includes(false) || tables.length !== collections.length;
        // A permission or network error must not be interpreted as a missing table.
        install.disabled = failed;
        uninstall.disabled = failed;
        if (failed) {
            summary.textContent = 'Tabellenprüfung unvollständig. Bitte Details prüfen und die Seite neu laden.';
        }
        return !failed && count === 0;
    }

    // Handle the existing button before SWAC's default record-update listener.
    button.addEventListener('click', async event => {
        event.preventDefault();
        event.stopImmediatePropagation();
        if (button.disabled) {
            return;
        }
        button.disabled = install.disabled = uninstall.disabled = true;
        const errors = [];
        for (const { collection, url, missing } of tables) {
            if (!missing.length) {
                continue;
            }
            summary.textContent = collection.fromName + ' wird aktualisiert …';
            try {
                const remaining = await getMissingAttributes(url, missing);
                if (manager.hidden) {
                    errors.push('Instanz gewechselt. Weitere Änderungen wurden abgebrochen.');
                    break;
                }
                if (remaining === null) {
                    throw new Error('Tabelle fehlt inzwischen.');
                }
                if (!remaining.length) {
                    continue;
                }
                const updateUrl = new URL(url);
                updateUrl.pathname += '/addAttributes';
                const response = await fetch(updateUrl, {
                    method: 'PUT',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(remaining)
                });
                if (!response.ok) {
                    const error = await response.json().catch(() => null);
                    throw new Error(error?.errors?.join(' ') || 'HTTP ' + response.status);
                }
            } catch (error) {
                errors.push(collection.fromName + ': ' + error.message);
            }
        }
        summary.textContent = '';
        const complete = await refresh();
        if (errors.length) {
            summary.append(' Aktualisierung fehlgeschlagen: ' + errors.join(' · '));
        } else if (complete) {
            summary.textContent = 'Spalten der vorhandenen Tabellen sind vollständig.';
        } else if (!summary.textContent) {
            summary.textContent = 'Es fehlen weiterhin Spalten. Bitte Details prüfen.';
        }
    }, true);
    refresh();
}

function setupCronMigration(source) {
    const section = document.querySelector('#adm_cron_migration');
    const preview = section.querySelector('[data-preview]');
    const result = section.querySelector('[data-result]');
    section.hidden = !source;
    preview.disabled = false;
    preview.onclick = null;
    result.replaceChildren();
    if (!source) {
        return;
    }

    const url = new URL('../../smartdatajobs/jobexecution/cronMigration', document.baseURI);
    url.searchParams.set('target', source);

    async function request(plan) {
        const response = await fetch(url, plan ? {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(plan)
        } : { cache: 'no-store' });
        const data = await response.json().catch(() => null);
        if (!response.ok) {
            throw new Error(data?.error || data?.errors?.join(' ') || `HTTP ${response.status}`);
        }
        return data;
    }

    async function loadPreview() {
        preview.disabled = true;
        result.textContent = 'Vorschau wird geladen …';
        try {
            const plan = await request();
            if (preview.onclick !== loadPreview) {
                return;
            }
            result.replaceChildren();
            if (!plan.needed) {
                result.textContent = 'Das Cron-Schema ist bereits aktuell.';
                return;
            }
            if (plan.unassigned.length) {
                result.textContent = 'Ordne zuerst diese Verbindungen einer Pipeline zu: ' + plan.unassigned.join(', ');
                return;
            }
            appendMigrationList(result, 'Wiederkehrende Pipeline-Timer', plan.timers.map(timer =>
                `${timer.name} (#${timer.id}): ${timer.seconds} s → ${timer.cron} (${timer.cadence} s)`));
            appendMigrationList(result, 'Diese Job-Timer entfallen', plan.standalone.map(timer =>
                `${timer.name} (#${timer.id})${timer.seconds ? ', alle ' + timer.seconds + ' s' : ''}${timer.start ? ', Start ' + timer.start : ''}`));
            const apply = document.createElement('button');
            apply.type = 'button';
            apply.className = 'uk-button uk-button-primary uk-button-small';
            apply.textContent = 'Migration anwenden';
            result.append(apply);
            apply.onclick = async () => {
                if (!window.confirm('Timer umstellen und die alten Timer-Spalten entfernen?')) {
                    return;
                }
                apply.disabled = true;
                preview.disabled = true;
                try {
                    await request(plan);
                    if (preview.onclick === loadPreview) {
                        result.textContent = 'Cron-Migration abgeschlossen. Die Timer werden beim nächsten StartAll eingeplant.';
                    }
                } catch (error) {
                    if (preview.onclick === loadPreview) {
                        result.textContent = error.message;
                    }
                } finally {
                    if (preview.onclick === loadPreview) {
                        preview.disabled = false;
                    }
                }
            };
        } catch (error) {
            if (preview.onclick === loadPreview) {
                result.textContent = error.message;
            }
        } finally {
            if (preview.onclick === loadPreview) {
                preview.disabled = false;
            }
        }
    }

    preview.onclick = loadPreview;
}

function appendMigrationList(container, title, entries) {
    if (!entries.length) {
        return;
    }
    const heading = document.createElement('strong');
    heading.textContent = title;
    const list = document.createElement('ul');
    for (const entry of entries) {
        const item = document.createElement('li');
        item.textContent = entry;
        list.append(item);
    }
    container.append(heading, list);
}
