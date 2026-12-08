document.addEventListener('swac_select_target_selection_changed', event => {
    const source = event.detail.requestor.getInputs()[0]?.name;
    const section = document.querySelector('#adm_pipeline_migration');
    const preview = section.querySelector('[data-preview]');
    const result = section.querySelector('[data-result]');
    section.hidden = !source;
    preview.disabled = false;
    preview.onclick = null;
    result.replaceChildren();
    if (!source) {
        return;
    }

    const url = new URL('../../smartdatajobs/pipelineMigration', document.baseURI);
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
            const notes = document.createElement('ul');
            const addNote = text => {
                const item = document.createElement('li');
                item.textContent = text;
                notes.append(item);
            };
            if (plan.schemaNeeded) {
                addNote('Das Pipeline-Schema wird eingerichtet.');
            }
            for (const pipeline of plan.pipelines) {
                const timer = pipeline.timerrepeatsecs > 0 ? `alle ${pipeline.timerrepeatsecs} s` : 'einmalig';
                const bounds = [pipeline.timerstart && `ab ${pipeline.timerstart}`,
                    pipeline.timerstop && `bis ${pipeline.timerstop}`].filter(Boolean).join(' ');
                const hasTimer = pipeline.timerstart || pipeline.timerrepeatsecs > 0;
                const schedule = hasTimer ? `, Timer ${timer}${bounds ? ' ' + bounds : ''}${pipeline.timerenabled ? '' : ' (deaktiviert)'}` : '';
                addNote(`${pipeline.name} · ${pipeline.edges.length} Verbindungen${schedule}`);
            }
            for (const edges of plan.unassigned) {
                addNote(`Manuell zuordnen: ${edges.join(', ')}`);
            }
            if (!notes.childElementCount) {
                result.textContent = 'Keine alten Jobketten zur Migration gefunden.';
                return;
            }
            result.append(notes);
            if (!plan.schemaNeeded && !plan.pipelines.length) {
                return;
            }
            const apply = document.createElement('button');
            apply.type = 'button';
            apply.className = 'uk-button uk-button-primary uk-button-small';
            apply.textContent = 'Migration anwenden';
            result.append(apply);
            apply.onclick = async () => {
                if (!window.confirm('Pipeline-Migration für das ausgewählte Ziel anwenden?')) {
                    return;
                }
                apply.disabled = true;
                preview.disabled = true;
                try {
                    const applied = await request(plan);
                    if (preview.onclick === loadPreview) {
                        const pending = applied.unassigned.length ? ' Manuelle Zuordnungen bleiben offen.' : '';
                        const summary = applied.pipelines.length
                            ? `${applied.pipelines.length} Pipelines angelegt.` : 'Pipeline-Schema eingerichtet.';
                        result.textContent = summary + pending;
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
});
