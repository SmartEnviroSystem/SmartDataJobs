document.addEventListener('swac_select_target_selection_changed', event => {
    const source = event.detail.requestor.getInputs()[0]?.name;
    const section = document.querySelector('#adm_object_links');
    const preview = section.querySelector('[data-preview]');
    const result = section.querySelector('[data-result]');
    section.hidden = !source;
    preview.disabled = false;
    preview.onclick = null;
    result.replaceChildren();
    if (!source) {
        return;
    }

    const url = new URL('../../smartdatajobs/jobexecution/objectLinks', document.baseURI);
    url.searchParams.set('target', source);

    async function run(message, plan) {
        preview.disabled = true;
        result.textContent = message;
        try {
            const response = await fetch(url, plan ? {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(plan)
            } : { cache: 'no-store' });
            const data = await response.json().catch(() => null);
            if (!response.ok) {
                throw new Error(data?.error || data?.errors?.join(' ') || `HTTP ${response.status}`);
            }
            if (preview.onclick === loadPreview) {
                show(data, Boolean(plan));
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
    }

    function show(plan, applied) {
        result.replaceChildren();
        if (applied) {
            result.textContent = `${plan.links.length} Verknüpfungen angelegt.`;
            return;
        }
        appendMigrationList(result, 'Neue Verknüpfungen', plan.links.map(link =>
            `${link.jobname} (#${link.job}) → ${link.objectname} (#${link.object}), Tabelle ${link.collection}`));
        appendMigrationList(result, 'Nicht zugeordnet, mehrere Objekte nutzen dieselbe Tabelle', plan.shared);
        appendMigrationList(result, 'Nicht lesbare Jobs', plan.failed);
        if (!plan.links.length && plan.tableExists) {
            result.append('Es fehlen keine Verknüpfungen.');
            return;
        }
        const apply = document.createElement('button');
        apply.type = 'button';
        apply.className = 'uk-button uk-button-primary uk-button-small';
        apply.textContent = 'Verknüpfungen anlegen';
        apply.onclick = () => run('Verknüpfungen werden angelegt …', plan);
        result.append(apply);
    }

    function loadPreview() {
        return run('Vorschau wird geladen …');
    }

    preview.onclick = loadPreview;
});
