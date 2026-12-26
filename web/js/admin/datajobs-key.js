document.addEventListener('swac_select_target_selection_changed', event => {
    const target = event.detail.requestor.getInputs()[0]?.name;
    setupReferenceKey(target, '#adm_datajobs_key', 'datajobs', 'datajobsKey');
    setupReferenceKey(target, '#adm_observedobject_key', 'tbl_observedobject', 'observedObjectKey');
});

function setupReferenceKey(target, selector, table, endpoint) {
    const section = document.querySelector(selector);
    const preview = section.querySelector('[data-preview]');
    const result = section.querySelector('[data-result]');
    section.hidden = !target;
    preview.disabled = false;
    preview.onclick = null;
    result.replaceChildren();
    if (!target) {
        return;
    }

    const url = new URL('../../smartdatajobs/jobexecution/' + endpoint, document.baseURI);
    url.searchParams.set('target', target);
    const load = () => run();
    preview.onclick = load;

    async function run(plan) {
        if (preview.disabled || preview.onclick !== load) {
            return;
        }
        preview.disabled = true;
        result.textContent = plan ? 'Primärschlüssel wird angelegt …' : 'Prüfe ' + table + '.id …';
        try {
            const response = await fetch(url, plan ? {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(plan)
            } : { cache: 'no-store' });
            const data = await response.json().catch(() => null);
            if (!response.ok || !data) {
                throw new Error(data?.error || data?.errors?.join(' ') || `HTTP ${response.status}`);
            }
            if (preview.onclick !== load) {
                return;
            }
            const messages = {
                present: plan
                    ? 'Primärschlüssel angelegt. Bitte die fehlenden Tabellen oben über „Installieren“ nachinstallieren.'
                    : table + '.id ist bereits eindeutig. Keine Änderung erforderlich.',
                missingTable: table === 'tbl_observedobject'
                    ? 'tbl_observedobject fehlt. Bitte zuerst die SmartMonitoring-Objekttabelle einrichten.'
                    : 'datajobs fehlt. Bitte zuerst die Basistabellen installieren.',
                missingId: 'Die Spalte id fehlt. Bitte das Schema manuell prüfen.',
                otherKey: 'Ein anderer Primärschlüssel ist vorhanden. Bitte das Schema manuell prüfen.',
                invalidIds: `${data.rows} Zeilen geprüft. ${data.nulls} Zeilen ohne ID und ${data.duplicates} zusätzliche Zeilen mit gleicher ID. Bitte diese Daten zuerst prüfen.`,
                ready: `${data.rows} Zeilen geprüft. Alle IDs sind eindeutig und vollständig. Beim Anlegen wird die Tabelle kurz exklusiv gesperrt.`
            };
            result.textContent = `${target} · ${data.database} · ${messages[data.status] || 'Unbekannter Prüfstatus.'}`;
            if (data.duplicateIds?.length) {
                const list = document.createElement('ul');
                for (const entry of data.duplicateIds) {
                    const item = document.createElement('li');
                    item.textContent = `ID ${entry.id} · ${entry.count} Zeilen · ${entry.sources}`;
                    list.append(item);
                }
                result.append(' Mehrfach vorhandene IDs (maximal 20)', list);
            }
            if (!plan && data.status === 'ready') {
                const apply = document.createElement('button');
                apply.type = 'button';
                apply.className = 'uk-button uk-button-primary uk-button-small uk-margin-small-left';
                apply.textContent = 'Primärschlüssel auf ' + table + '.id anlegen';
                apply.onclick = () => run(data);
                result.append(apply);
            }
        } catch (error) {
            if (preview.onclick === load) {
                result.textContent = error.message;
            }
        } finally {
            if (preview.onclick === load) {
                preview.disabled = false;
            }
        }
    }
}
