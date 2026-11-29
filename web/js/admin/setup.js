window['select_target_options'] = {
    showWhenNoData: true
};

window['adm_presets_options'] = {
    showWhenNoData: true
};

document.addEventListener('swac_select_target_selection_changed', async function (evt) {
    const source = evt.detail.requestor.getInputs()[0]?.name;
    const updatesElem = document.querySelector('#adm_schema_updates');
    updatesElem.replaceChildren();
    const presetsElem = document.querySelector('#adm_presets');
    presetsElem.hidden = !source;
    if (!source) {
        return;
    }
    const url = '/' + source + '/smartdata/[iface]/[fromName]?storage=smartmonitoring';
    showSchemaUpdates(updatesElem, presetsElem, url);
    if (window['adm_presets_options'].targetSource?.url === url) {
        return;
    }
    window['adm_presets_options'].targetSource = {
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

    if (!presetsElem.hasAttribute('swa')) {
        presetsElem.setAttribute('swa', presetsElem.dataset.swa);
        const { default: ViewHandler } = await import('/SWAC/swac/ViewHandler.js');
        await new ViewHandler().load(presetsElem);
    } else if (presetsElem.swac_comp?.options) {
        presetsElem.swac_comp.options.targetSource = window['adm_presets_options'].targetSource;
        presetsElem.swac_comp.reload();
    }
});

async function getMissingAttributes(url, attributes) {
    const response = await fetch(url, { cache: 'no-store' });
    const schema = await response.json();
    if (response.status === 404) {
        return null;
    }
    if (!response.ok || !Array.isArray(schema.attributes)) {
        throw new Error(schema.errors?.join(' ') || `HTTP ${response.status}`);
    }

    const existing = new Set(schema.attributes.map(attribute => attribute.name));
    return attributes.filter(attribute => !existing.has(attribute.name));
}

async function showSchemaUpdates(container, presetsElem, targetUrl) {
    const results = document.createElement('div');
    container.append(results);
    try {
        const presetUrl = presetsElem.dataset.swa.split(' FROM ')[1];
        const response = await fetch(presetUrl, { cache: 'no-store' });
        if (!response.ok) {
            throw new Error(`HTTP ${response.status}`);
        }
        const preset = await response.json();
        const collections = preset.list.flatMap(entry => entry.collections ?? []);
        await Promise.all(collections.map(async collection => {
            const url = new URL(targetUrl.replace('[iface]', 'collection')
                .replace('[fromName]', encodeURIComponent(collection.fromName)), document.baseURI);
            try {
                const missing = await getMissingAttributes(url, collection.body.attributes);
                if (!missing?.length) {
                    return;
                }

                const row = document.createElement('p');
                const status = document.createElement('span');
                status.textContent = `${collection.fromName}: ${missing.map(attribute => attribute.name).join(', ')} `;
                const button = document.createElement('button');
                button.type = 'button';
                button.className = 'uk-button uk-button-default uk-button-small';
                button.textContent = 'Spalten nachrüsten';
                row.append(status, button);
                results.append(row);

                button.addEventListener('click', async () => {
                    button.disabled = true;
                    try {
                        const stillMissing = await getMissingAttributes(url, missing);
                        if (stillMissing === null) {
                            throw new Error('Die Tabelle ist nicht mehr vorhanden.');
                        }
                        if (stillMissing.length > 0) {
                            const updateUrl = new URL(url);
                            updateUrl.pathname += '/addAttributes';
                            const update = await fetch(updateUrl, {
                                method: 'PUT',
                                headers: { 'Content-Type': 'application/json' },
                                body: JSON.stringify(stillMissing)
                            });
                            if (!update.ok) {
                                const error = await update.json().catch(() => null);
                                throw new Error(error?.errors?.join(' ') || `HTTP ${update.status}`);
                            }
                        }
                        status.textContent = `${collection.fromName}: Spalten vollständig.`;
                        button.remove();
                    } catch (error) {
                        status.textContent = `${collection.fromName}: Nachrüstung fehlgeschlagen. ${error.message} `;
                        button.disabled = false;
                    }
                });
            } catch (error) {
                const status = document.createElement('p');
                status.textContent = `${collection.fromName}: Spaltenprüfung fehlgeschlagen. ${error.message}`;
                results.append(status);
            }
        }));
    } catch (error) {
        results.textContent = `Preset konnte nicht geprüft werden. ${error.message}`;
    }
}
