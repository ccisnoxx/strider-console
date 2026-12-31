"""SQLite 测试兼容层的导入路径与建库回归测试。"""

import ast
from pathlib import Path


def _dotted_name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        parent = _dotted_name(node.value)
        return f"{parent}.{node.attr}" if parent else None
    return None


def _uses_noncanonical_sqlite_compat_import(tree: ast.AST) -> bool:
    importlib_names = {"importlib"}
    importlib_util_names = {"importlib.util"}
    importlib_machinery_names = {"importlib.machinery"}
    import_module_names = set()
    spec_finder_names = set()
    spec_loader_names = set()
    module_from_spec_names = set()
    source_loader_names = set()
    source_finder_names = set()
    machinery_loader_names = {
        "SourceFileLoader",
        "SourcelessFileLoader",
        "ExtensionFileLoader",
        "NamespaceLoader",
        "FileLoader",
    }
    machinery_finder_names = {
        "BuiltinImporter",
        "FrozenImporter",
        "FileFinder",
        "PathFinder",
        "WindowsRegistryFinder",
    }
    runpy_names = {"runpy"}
    run_module_names = set()
    builtins_names = {"builtins"}
    builtin_import_names = {"__import__"}
    getattr_names = {"getattr"}

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "importlib":
                    importlib_names.add(alias.asname or alias.name)
                if alias.name == "importlib.util":
                    importlib_util_names.add(alias.asname or alias.name)
                if alias.name == "importlib.machinery":
                    importlib_machinery_names.add(alias.asname or alias.name)
                if alias.name == "runpy":
                    runpy_names.add(alias.asname or alias.name)
                if alias.name == "builtins":
                    builtins_names.add(alias.asname or alias.name)
                if alias.name == "_sqlite_compat":
                    return True
        elif isinstance(node, ast.ImportFrom):
            if node.module == "_sqlite_compat" and node.level == 0:
                return True
            if node.module == "importlib":
                for alias in node.names:
                    if alias.name == "import_module":
                        import_module_names.add(alias.asname or alias.name)
                    if alias.name == "util":
                        importlib_util_names.add(alias.asname or alias.name)
                    if alias.name == "machinery":
                        importlib_machinery_names.add(alias.asname or alias.name)
            if node.module == "importlib.util":
                for alias in node.names:
                    if alias.name == "find_spec":
                        spec_finder_names.add(alias.asname or alias.name)
                    if alias.name == "spec_from_file_location":
                        spec_loader_names.add(alias.asname or alias.name)
                    if alias.name == "spec_from_loader":
                        spec_loader_names.add(alias.asname or alias.name)
                    if alias.name == "module_from_spec":
                        module_from_spec_names.add(alias.asname or alias.name)
            if node.module == "importlib.machinery":
                for alias in node.names:
                    if alias.name in machinery_loader_names:
                        source_loader_names.add(alias.asname or alias.name)
                    if alias.name in machinery_finder_names:
                        source_finder_names.add(alias.asname or alias.name)
            if node.module == "runpy":
                for alias in node.names:
                    if alias.name == "run_module":
                        run_module_names.add(alias.asname or alias.name)
            if node.module == "builtins":
                for alias in node.names:
                    if alias.name == "__import__":
                        builtin_import_names.add(alias.asname or alias.name)
                    if alias.name == "getattr":
                        getattr_names.add(alias.asname or alias.name)

    importlib_util_names.update(f"{name}.util" for name in importlib_names)
    importlib_machinery_names.update(f"{name}.machinery" for name in importlib_names)

    def _assignment_targets(node: ast.AST) -> list[ast.Name]:
        def unpack_targets(target: ast.AST) -> list[ast.Name]:
            if isinstance(target, ast.Name):
                return [target]
            if isinstance(target, (ast.Tuple, ast.List)):
                names = []
                for item in target.elts:
                    names.extend(unpack_targets(item))
                return names
            return []

        if isinstance(node, ast.Assign):
            names = []
            for target in node.targets:
                names.extend(unpack_targets(target))
            return names
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            return [node.target]
        return []

    def _assignment_alias_pairs(node: ast.AST) -> list[tuple[ast.Name, ast.AST]]:
        def pair_target(target: ast.AST, value: ast.AST) -> list[tuple[ast.Name, ast.AST]]:
            if isinstance(target, ast.Name):
                return [(target, value)]
            if isinstance(target, (ast.Tuple, ast.List)) and isinstance(value, (ast.Tuple, ast.List)):
                pairs = []
                for target_item, value_item in zip(target.elts, value.elts, strict=False):
                    pairs.extend(pair_target(target_item, value_item))
                return pairs
            return []

        if isinstance(node, ast.Assign):
            pairs = []
            for target in node.targets:
                pairs.extend(pair_target(target, node.value))
            return pairs
        if isinstance(node, ast.AnnAssign) and node.value is not None:
            return pair_target(node.target, node.value)
        return []

    alias_assignments = [
        node
        for node in ast.walk(tree)
        if isinstance(node, (ast.Assign, ast.AnnAssign))
    ]
    keyword_mapping_mutations = [
        node
        for node in ast.walk(tree)
        if (
            isinstance(node, ast.AugAssign)
            and isinstance(node.target, ast.Name)
            and isinstance(node.op, ast.BitOr)
        )
        or (
            isinstance(node, ast.Expr)
            and isinstance(node.value, ast.Call)
            and isinstance(node.value.func, ast.Attribute)
            and node.value.func.attr in {"update", "setdefault", "clear"}
            and isinstance(node.value.func.value, ast.Name)
        )
        or (
            isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Subscript)
                and isinstance(target.value, ast.Name)
                for target in node.targets
            )
        )
        or (
            isinstance(node, ast.Delete)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Subscript)
            and isinstance(node.targets[0].value, ast.Name)
        )
    ]

    def _subscript_mapping_target(node: ast.AST) -> tuple[str, ast.AST, ast.AST | None] | None:
        if isinstance(node, ast.Assign):
            targets = node.targets
            if len(targets) != 1 or not isinstance(targets[0], ast.Subscript):
                return None
            target = targets[0]
            if not isinstance(target.value, ast.Name):
                return None
            return target.value.id, target.slice, node.value
        if isinstance(node, ast.Delete) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Subscript):
            target = node.targets[0]
            if isinstance(target.value, ast.Name):
                return target.value.id, target.slice, None
        return None

    keyword_mapping_variables: dict[str, dict[str, ast.AST]] = {}

    def _static_string(
        value: ast.AST,
        variables: dict[str, dict[str, ast.AST]] | None = None,
        seen: set[str] | None = None,
        literal_variables: dict[str, str] | None = None,
    ) -> str | None:
        variables = keyword_mapping_variables if variables is None else variables
        seen = set() if seen is None else seen
        literal_variables = static_string_variables if literal_variables is None else literal_variables
        if isinstance(value, ast.Constant) and isinstance(value.value, str):
            return value.value
        if isinstance(value, ast.Name) and value.id not in seen:
            seen.add(value.id)
            # Constant aliases are represented as a one-item static mapping
            # only when they are used as a keyword value below. Resolve them
            # from the assignment tree through the separate literal table.
            literal = literal_variables.get(value.id)
            if literal is not None:
                return literal
        if isinstance(value, ast.BinOp) and isinstance(value.op, ast.Add):
            left = _static_string(value.left, variables, seen, literal_variables)
            right = _static_string(value.right, variables, seen, literal_variables)
            if left is not None and right is not None:
                return left + right
        return None

    static_string_variables: dict[str, str] = {}
    for assignment in sorted(alias_assignments, key=lambda node: (node.lineno, node.col_offset)):
        for target, value in _assignment_alias_pairs(assignment):
            literal = _static_string(value, variables={})
            if literal is None:
                static_string_variables.pop(target.id, None)
            else:
                static_string_variables[target.id] = literal

    def _static_keyword_mapping(
        value: ast.AST,
        seen: set[str] | None = None,
        variables: dict[str, dict[str, ast.AST]] | None = None,
        literal_variables: dict[str, str] | None = None,
    ) -> dict[str, ast.AST] | None:
        def freeze(value: ast.AST) -> ast.AST:
            literal = _static_string(
                value, variables, literal_variables=literal_variables
            )
            return ast.Constant(value=literal) if literal is not None else value

        seen = set() if seen is None else seen
        variables = keyword_mapping_variables if variables is None else variables
        if isinstance(value, ast.Name):
            if value.id in seen:
                return None
            seen.add(value.id)
            mapping = variables.get(value.id)
            return dict(mapping) if mapping is not None else None
        if isinstance(value, ast.Dict):
            mapping = {}
            for key, item in zip(value.keys, value.values, strict=False):
                if key is None:
                    nested = _static_keyword_mapping(item, seen, variables, literal_variables)
                    if nested is not None:
                        mapping.update(nested)
                else:
                    key_name = _static_string(key, variables, literal_variables=literal_variables)
                    if key_name is not None:
                        mapping[key_name] = freeze(item)
            return mapping
        if isinstance(value, ast.BinOp) and isinstance(value.op, ast.BitOr):
            left = _static_keyword_mapping(value.left, seen, variables, literal_variables)
            right = _static_keyword_mapping(value.right, seen, variables, literal_variables)
            if left is None or right is None:
                return None
            left.update(right)
            return left
        if isinstance(value, ast.Call) and isinstance(value.func, ast.Name) and value.func.id == "dict":
            mapping = {}
            for argument in value.args:
                if not isinstance(argument, (ast.List, ast.Tuple)):
                    return None
                for item in argument.elts:
                    if not isinstance(item, (ast.List, ast.Tuple)) or len(item.elts) != 2:
                        return None
                    key_name = _static_string(item.elts[0], variables, literal_variables=literal_variables)
                    if key_name is None:
                        return None
                    mapping[key_name] = freeze(item.elts[1])
            for keyword in value.keywords:
                if keyword.arg is None:
                    nested = _static_keyword_mapping(keyword.value, seen, variables, literal_variables)
                    if nested is not None:
                        mapping.update(nested)
                else:
                    mapping[keyword.arg] = freeze(keyword.value)
            return mapping
        return None

    # Evaluate mapping bindings in source order. This keeps a later unknown
    # reassignment from leaving an obsolete static **kwargs value alive.
    mapping_operations = [*alias_assignments, *keyword_mapping_mutations]
    mapping_operations.sort(key=lambda node: (node.lineno, node.col_offset))
    call_nodes = [node for node in ast.walk(tree) if isinstance(node, ast.Call)]
    string_state_at_event: dict[int, dict[str, str]] = {}
    string_events = [(node.lineno, node.col_offset, 0, node) for node in alias_assignments]
    string_events.extend((node.lineno, node.col_offset, 1, node) for node in call_nodes)
    string_events.sort(key=lambda item: item[:3])
    string_state: dict[str, str] = {}
    for _, _, kind, event in string_events:
        string_state_at_event[id(event)] = dict(string_state)
        if kind != 0:
            continue
        for target, value in _assignment_alias_pairs(event):
            literal = _static_string(value, variables={}, literal_variables=string_state)
            if literal is None:
                string_state.pop(target.id, None)
            else:
                string_state[target.id] = literal
    for operation in mapping_operations:
        subscript = _subscript_mapping_target(operation)
        if subscript is not None:
            target, key, value = subscript
            key_name = _static_string(
                key, literal_variables=string_state_at_event.get(id(operation), {})
            )
            mapping = keyword_mapping_variables.get(target)
            if key_name is None or mapping is None:
                keyword_mapping_variables.pop(target, None)
            elif value is None:
                mapping.pop(key_name, None)
            else:
                literal = _static_string(
                    value, literal_variables=string_state_at_event.get(id(operation), {})
                )
                mapping[key_name] = ast.Constant(value=literal) if literal is not None else value
            continue
        if isinstance(operation, (ast.Assign, ast.AnnAssign)):
            for target, value in _assignment_alias_pairs(operation):
                mapping = _static_keyword_mapping(
                    value, literal_variables=string_state_at_event.get(id(operation), {})
                )
                if mapping is None:
                    keyword_mapping_variables.pop(target.id, None)
                else:
                    keyword_mapping_variables[target.id] = mapping
            continue
        if isinstance(operation, ast.AugAssign):
            target = operation.target.id
            nested = _static_keyword_mapping(
                operation.value, literal_variables=string_state_at_event.get(id(operation), {})
            )
            if nested is None:
                keyword_mapping_variables.pop(target, None)
            else:
                merged = dict(keyword_mapping_variables.get(target, {}))
                merged.update(nested)
                keyword_mapping_variables[target] = merged
            continue
        mutation = operation.value
        target = mutation.func.value.id
        if mutation.func.attr == "clear":
            keyword_mapping_variables.setdefault(target, {}).clear()
            continue
        if mutation.func.attr == "setdefault":
            if not mutation.args:
                keyword_mapping_variables.pop(target, None)
                continue
            key_name = _static_string(
                mutation.args[0], literal_variables=string_state_at_event.get(id(operation), {})
            )
            if key_name is None:
                keyword_mapping_variables.pop(target, None)
                continue
            if key_name not in keyword_mapping_variables.get(target, {}):
                if len(mutation.args) < 2:
                    keyword_mapping_variables.pop(target, None)
                    continue
                value = mutation.args[1]
                literal = _static_string(
                    value,
                    literal_variables=string_state_at_event.get(id(operation), {}),
                )
                keyword_mapping_variables.setdefault(target, {})[key_name] = (
                    ast.Constant(value=literal) if literal is not None else value
                )
            continue
        update = {}
        if mutation.args:
            nested = _static_keyword_mapping(
                mutation.args[0], literal_variables=string_state_at_event.get(id(operation), {})
            )
            if nested is not None:
                update.update(nested)
            else:
                keyword_mapping_variables.pop(target, None)
                continue
        for keyword in mutation.keywords:
            if keyword.arg is None:
                nested = _static_keyword_mapping(
                    keyword.value, literal_variables=string_state_at_event.get(id(operation), {})
                )
                if nested is not None:
                    update.update(nested)
                else:
                    keyword_mapping_variables.pop(target, None)
                    break
            else:
                value = keyword.value
                literal = _static_string(
                    value,
                    literal_variables=string_state_at_event.get(id(operation), {}),
                )
                update[keyword.arg] = ast.Constant(value=literal) if literal is not None else value
        else:
            merged = dict(keyword_mapping_variables.get(target, {}))
            merged.update(update)
            keyword_mapping_variables[target] = merged

    # Keep the mapping visible at each call site. Mapping aliases retain object
    # identity so a mutation through one name is visible through every alias.
    mapping_state_at_call: dict[int, dict[str, dict[str, ast.AST]]] = {}
    events = [(node.lineno, node.col_offset, 0, node) for node in mapping_operations]
    events.extend((node.lineno, node.col_offset, 1, node) for node in call_nodes)
    events.sort(key=lambda item: item[:3])
    objects: dict[str, dict[str, ast.AST]] = {}
    for _, _, kind, event in events:
        if kind == 1:
            mapping_state_at_call[id(event)] = {
                name: dict(mapping) for name, mapping in objects.items()
            }
            continue
        subscript = _subscript_mapping_target(event)
        if subscript is not None:
            target, key, value = subscript
            key_name = _static_string(
                key,
                variables=objects,
                literal_variables=string_state_at_event.get(id(event), {}),
            )
            mapping = objects.get(target)
            if key_name is None or mapping is None:
                objects.pop(target, None)
            elif value is None:
                mapping.pop(key_name, None)
            else:
                literal = _static_string(
                    value,
                    variables=objects,
                    literal_variables=string_state_at_event.get(id(event), {}),
                )
                mapping[key_name] = ast.Constant(value=literal) if literal is not None else value
            continue
        if isinstance(event, (ast.Assign, ast.AnnAssign)):
            if isinstance(event, ast.Assign) and len(event.targets) > 1:
                shared_value = event.value
                if isinstance(shared_value, ast.Name) and shared_value.id in objects:
                    shared_mapping = objects[shared_value.id]
                else:
                    shared_mapping = _static_keyword_mapping(
                        shared_value,
                        variables=objects,
                        literal_variables=string_state_at_event.get(id(event), {}),
                    )
                for target in event.targets:
                    if isinstance(target, ast.Name) and shared_mapping is not None:
                        objects[target.id] = shared_mapping
                    elif isinstance(target, ast.Name):
                        objects.pop(target.id, None)
                continue
            for target, value in _assignment_alias_pairs(event):
                if isinstance(value, ast.Name) and value.id in objects:
                    objects[target.id] = objects[value.id]
                    continue
                state = objects
                mapping = _static_keyword_mapping(
                    value,
                    variables=state,
                    literal_variables=string_state_at_event.get(id(event), {}),
                )
                if mapping is None:
                    objects.pop(target.id, None)
                else:
                    objects[target.id] = mapping
            continue
        if isinstance(event, ast.AugAssign):
            target = event.target.id
            nested = _static_keyword_mapping(
                event.value,
                variables=objects,
                literal_variables=string_state_at_event.get(id(event), {}),
            )
            if nested is None or target not in objects:
                objects.pop(target, None)
            else:
                objects[target].update(nested)
            continue
        mutation = event.value
        target = mutation.func.value.id
        if mutation.func.attr == "clear":
            if target in objects:
                objects[target].clear()
            continue
        if mutation.func.attr == "setdefault":
            if not mutation.args or target not in objects:
                objects.pop(target, None)
                continue
            key_name = _static_string(
                mutation.args[0],
                variables=objects,
                literal_variables=string_state_at_event.get(id(event), {}),
            )
            if key_name is None:
                objects.pop(target, None)
                continue
            if key_name not in objects[target]:
                if len(mutation.args) < 2:
                    objects.pop(target, None)
                    continue
                value = mutation.args[1]
                literal = _static_string(
                    value,
                    variables=objects,
                    literal_variables=string_state_at_event.get(id(event), {}),
                )
                objects[target][key_name] = ast.Constant(value=literal) if literal is not None else value
            continue
        if target not in objects:
            continue
        update = {}
        if mutation.args:
            nested = _static_keyword_mapping(
                mutation.args[0],
                variables=objects,
                literal_variables=string_state_at_event.get(id(event), {}),
            )
            if nested is None:
                objects.pop(target, None)
                continue
            update.update(nested)
        valid = True
        for keyword in mutation.keywords:
            if keyword.arg is None:
                nested = _static_keyword_mapping(
                    keyword.value,
                    variables=objects,
                    literal_variables=string_state_at_event.get(id(event), {}),
                )
                if nested is None:
                    objects.pop(target, None)
                    valid = False
                    break
                update.update(nested)
            else:
                value = keyword.value
                literal = _static_string(
                    value,
                    variables=objects,
                    literal_variables=string_state_at_event.get(id(event), {}),
                )
                update[keyword.arg] = ast.Constant(value=literal) if literal is not None else value
        if valid:
            objects[target].update(update)

    def _call_argument(
        call: ast.Call,
        positional_index: int,
        keyword_names: set[str],
        mapping_variables: dict[str, dict[str, ast.AST]] | None = None,
        literal_variables: dict[str, str] | None = None,
    ) -> ast.AST | None:
        keyword_values = {}
        for keyword in call.keywords:
            if keyword.arg is None:
                nested = _static_keyword_mapping(
                    keyword.value,
                    variables=mapping_variables,
                    literal_variables=literal_variables,
                )
                if nested is not None:
                    keyword_values.update(nested)
            else:
                keyword_values[keyword.arg] = keyword.value
        for name in keyword_names:
            if name in keyword_values:
                value = keyword_values[name]
                literal = _static_string(value, mapping_variables, literal_variables=literal_variables)
                return ast.Constant(value=literal) if literal is not None else value
        if len(call.args) > positional_index:
            value = call.args[positional_index]
            literal = _static_string(value, mapping_variables, literal_variables=literal_variables)
            return ast.Constant(value=literal) if literal is not None else value
        return None

    def _copy_name_aliases(source: str, target: str) -> bool:
        changed = False
        for names in (
            importlib_names,
            importlib_util_names,
            importlib_machinery_names,
            import_module_names,
            spec_finder_names,
            spec_loader_names,
            module_from_spec_names,
            source_loader_names,
            source_finder_names,
            runpy_names,
            run_module_names,
            builtins_names,
            builtin_import_names,
            getattr_names,
        ):
            if source in names and target not in names:
                names.add(target)
                changed = True
        return changed

    def _getattr_reference(
        value: ast.AST, call: ast.Call | None = None
    ) -> tuple[str, str] | None:
        if not isinstance(value, ast.Call):
            return None
        if isinstance(value.func, ast.Name):
            if value.func.id not in getattr_names:
                return None
            if call is not None:
                previous = _alias_assignment_before(value.func.id, call)
                if previous is not None and not _alias_value_matches(
                    previous[1], getattr_names
                ):
                    return None
        elif isinstance(value.func, ast.Attribute):
            if value.func.attr != "getattr" or _dotted_name(value.func.value) not in builtins_names:
                return None
        else:
            return None
        if len(value.args) < 2:
            return None
        attr = _static_string(value.args[1])
        if attr is None:
            return None
        parent = _dotted_name(value.args[0])
        if parent is None:
            nested = _getattr_reference(value.args[0], call)
            parent = f"{nested[0]}.{nested[1]}" if nested else None
        return (parent, attr) if parent else None

    def _reference_dotted(
        value: ast.AST, call: ast.Call | None = None
    ) -> str | None:
        dotted = _dotted_name(value)
        if dotted:
            return dotted
        reference = _getattr_reference(value, call)
        if reference is None:
            return None
        return f"{reference[0]}.{reference[1]}"

    def _record_alias_assignment(value: ast.AST, target: str) -> bool:
        changed = False

        def add_alias(names: set[str]) -> None:
            nonlocal changed
            if target not in names:
                names.add(target)
                changed = True

        if isinstance(value, ast.Name):
            return _copy_name_aliases(value.id, target)
        if isinstance(value, ast.Attribute):
            parent = _reference_dotted(value.value)
            attr = value.attr
        else:
            reference = _getattr_reference(value)
            if reference is None:
                return False
            parent, attr = reference
        if parent in importlib_names and attr == "util":
            add_alias(importlib_util_names)
        if parent in importlib_names and attr == "machinery":
            add_alias(importlib_machinery_names)
        if parent in importlib_util_names:
            if attr == "find_spec":
                add_alias(spec_finder_names)
            if attr in {"spec_from_file_location", "spec_from_loader"}:
                add_alias(spec_loader_names)
            if attr == "module_from_spec":
                add_alias(module_from_spec_names)
        if parent in importlib_machinery_names:
            if attr in machinery_loader_names:
                add_alias(source_loader_names)
            if attr in machinery_finder_names:
                add_alias(source_finder_names)
        module_parent, _, machinery_class = parent.rpartition(".") if parent else ("", "", "")
        if (
            module_parent in importlib_machinery_names
            and machinery_class in machinery_finder_names
            and attr == "find_spec"
        ):
            add_alias(spec_finder_names)
        if parent in runpy_names and attr == "run_module":
            add_alias(run_module_names)
        if parent in builtins_names and attr == "__import__":
            add_alias(builtin_import_names)
        if parent in builtins_names and attr == "getattr":
            add_alias(getattr_names)
        if parent in source_finder_names and attr == "find_spec":
            add_alias(spec_finder_names)
        if parent in importlib_names and attr == "import_module":
            add_alias(import_module_names)
        return changed

    for _ in range(len(alias_assignments) + 1):
        changed = False
        for node in alias_assignments:
            for target, value in _assignment_alias_pairs(node):
                changed |= _record_alias_assignment(value, target.id)
        if not changed:
            break

    latest_alias_assignments: dict[str, tuple[ast.AST, ast.AST]] = {}
    ordered_alias_assignments: dict[str, list[tuple[ast.AST, ast.AST]]] = {}
    for assignment in sorted(alias_assignments, key=lambda node: (node.lineno, node.col_offset)):
        for target, value in _assignment_alias_pairs(assignment):
            latest_alias_assignments[target.id] = (assignment, value)
            ordered_alias_assignments.setdefault(target.id, []).append((assignment, value))

    def _alias_assignment_before(
        name: str, call: ast.Call
    ) -> tuple[ast.AST, ast.AST] | None:
        call_position = (call.lineno, call.col_offset)
        previous = [
            item
            for item in ordered_alias_assignments.get(name, [])
            if (item[0].lineno, item[0].col_offset) < call_position
        ]
        return previous[-1] if previous else None

    def _alias_value_matches(value: ast.AST, names: set[str]) -> bool:
        if isinstance(value, ast.Name):
            return value.id in names
        if isinstance(value, ast.Attribute):
            parent = _reference_dotted(value.value)
            attr = value.attr
        elif isinstance(value, ast.Call):
            reference = _getattr_reference(value)
            if reference is None:
                return False
            parent, attr = reference
        else:
            return False
        if names is getattr_names:
            return parent in builtins_names and attr == "getattr"
        if names is spec_finder_names:
            module_parent, _, machinery_class = parent.rpartition(".") if parent else ("", "", "")
            return (
                (parent in importlib_util_names and attr == "find_spec")
                or (parent in source_finder_names and attr == "find_spec")
                or (
                    module_parent in importlib_machinery_names
                    and machinery_class in machinery_finder_names
                    and attr == "find_spec"
                )
            )
        if names is spec_loader_names:
            return parent in importlib_util_names and attr in {
                "spec_from_file_location", "spec_from_loader"
            }
        if names is module_from_spec_names:
            return parent in importlib_util_names and attr == "module_from_spec"
        if names is import_module_names:
            return parent in importlib_names and attr == "import_module"
        if names is source_loader_names:
            return parent in importlib_machinery_names and attr in machinery_loader_names
        if names is source_finder_names:
            return parent in importlib_machinery_names and attr in machinery_finder_names
        if names is run_module_names:
            return parent in runpy_names and attr == "run_module"
        if names is builtin_import_names:
            return parent in builtins_names and attr == "__import__"
        return False

    def _alias_active(name: str, names: set[str], call: ast.Call) -> bool:
        if name not in names:
            return False
        previous = _alias_assignment_before(name, call)
        if previous is None:
            return True
        return _alias_value_matches(previous[1], names)

    def _is_spec_lookup_or_loader(call: ast.Call) -> bool:
        mapping_variables = mapping_state_at_call.get(id(call))
        first_arg = _call_argument(
            call,
            0,
            {"name", "fullname"},
            mapping_variables,
            string_state_at_event.get(id(call), {}),
        )
        if first_arg is None:
            return False
        if not isinstance(first_arg, ast.Constant) or first_arg.value != "_sqlite_compat":
            return False
        func = call.func
        if isinstance(func, ast.Name):
            return _alias_active(func.id, spec_finder_names, call) or _alias_active(
                func.id, spec_loader_names, call
            )
        dynamic_reference = _getattr_reference(func, call)
        if dynamic_reference is not None:
            parent, attr = dynamic_reference
            return (
                attr in {"find_spec", "spec_from_file_location", "spec_from_loader"}
                and parent in importlib_util_names
            )
        if not isinstance(func, ast.Attribute):
            return False
        dotted = _reference_dotted(func.value, call)
        return (
            func.attr in {"find_spec", "spec_from_file_location", "spec_from_loader"}
            and dotted in importlib_util_names
        )

    spec_state_at_call: dict[int, set[str]] = {}
    spec_events = [
        (node.lineno, node.col_offset, 0, node) for node in alias_assignments
    ]
    spec_events.extend(
        (node.lineno, node.col_offset, 1, node)
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
    )
    spec_events.sort(key=lambda item: item[:3])
    spec_state: set[str] = set()
    for _, _, kind, event in spec_events:
        if kind == 1:
            spec_state_at_call[id(event)] = set(spec_state)
            continue
        targets = _assignment_targets(event)
        if not targets:
            continue
        value = event.value if isinstance(event, (ast.Assign, ast.AnnAssign)) else None
        valid = isinstance(value, ast.Call) and _is_spec_lookup_or_loader(value)
        for target in targets:
            if valid:
                spec_state.add(target.id)
            else:
                spec_state.discard(target.id)

    machinery_finder_instances = set()

    def _is_machinery_finder_constructor(call: ast.Call) -> bool:
        func = call.func
        if isinstance(func, ast.Name):
            return _alias_active(func.id, source_finder_names, call)
        dynamic_reference = _getattr_reference(func, call)
        if dynamic_reference is not None:
            parent, attr = dynamic_reference
            return parent in importlib_machinery_names and attr in machinery_finder_names
        if not isinstance(func, ast.Attribute):
            return False
        return (
            func.attr in machinery_finder_names
            and _reference_dotted(func.value, call) in importlib_machinery_names
        )

    for node in ast.walk(tree):
        if not isinstance(node, (ast.Assign, ast.AnnAssign)):
            continue
        for target, value in _assignment_alias_pairs(node):
            if isinstance(value, ast.Call) and _is_machinery_finder_constructor(value):
                machinery_finder_instances.add(target.id)

    def _finder_instance_active(name: str, call: ast.Call) -> bool:
        if name not in machinery_finder_instances:
            return False
        previous = _alias_assignment_before(name, call)
        return bool(
            previous
            and isinstance(previous[1], ast.Call)
            and _is_machinery_finder_constructor(previous[1])
        )

    def _is_sqlite_spec_expression(
        node: ast.AST, spec_state: set[str], call: ast.Call | None = None
    ) -> bool:
        if isinstance(node, ast.Name):
            if node.id not in spec_state:
                return False
            latest = latest_alias_assignments.get(node.id)
            if latest is not None and call is not None and (
                latest[0].lineno,
                latest[0].col_offset,
            ) < (call.lineno, call.col_offset):
                return isinstance(latest[1], ast.Call) and _is_spec_lookup_or_loader(latest[1])
            return True
        return isinstance(node, ast.Call) and _is_spec_lookup_or_loader(node)

    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        mapping_variables = mapping_state_at_call.get(id(node))
        spec_state_for_call = spec_state_at_call.get(id(node), set())
        func = node.func
        module_argument = _call_argument(
            node,
            0,
            {"name", "fullname", "mod_name"},
            mapping_variables,
            string_state_at_event.get(id(node), {}),
        )
        spec_argument = _call_argument(
            node,
            0,
            {"spec"},
            mapping_variables,
            string_state_at_event.get(id(node), {}),
        )
        dynamic_reference = _getattr_reference(func, node)
        if dynamic_reference is not None:
            parent, attr = dynamic_reference
            if (
                attr == "module_from_spec"
                and parent in importlib_util_names
                and spec_argument is not None
                and _is_sqlite_spec_expression(spec_argument, spec_state_for_call, node)
            ):
                return True
            if isinstance(module_argument, ast.Constant) and module_argument.value == "_sqlite_compat":
                if parent in importlib_names and attr == "import_module":
                    return True
                if parent in importlib_util_names and attr in {
                    "find_spec",
                    "spec_from_file_location",
                    "spec_from_loader",
                }:
                    return True
                if parent in importlib_machinery_names and attr in machinery_loader_names:
                    return True
                if parent in runpy_names and attr == "run_module":
                    return True
                if parent in builtins_names and attr == "__import__":
                    return True
        if (
            isinstance(func, ast.Attribute)
            and func.attr == "module_from_spec"
            and _reference_dotted(func.value, node) in importlib_util_names
            and spec_argument is not None
            and _is_sqlite_spec_expression(spec_argument, spec_state_for_call, node)
        ):
            return True
        if (
            isinstance(func, ast.Name)
            and _alias_active(func.id, module_from_spec_names, node)
            and spec_argument is not None
            and _is_sqlite_spec_expression(spec_argument, spec_state_for_call, node)
        ):
            return True
        if not isinstance(module_argument, ast.Constant) or module_argument.value != "_sqlite_compat":
            continue
        if (
            isinstance(func, ast.Attribute)
            and func.attr == "import_module"
            and _reference_dotted(func.value, node) in importlib_names
        ):
            return True
        if (
            isinstance(func, ast.Attribute)
            and func.attr in {"spec_from_file_location", "spec_from_loader"}
            and _reference_dotted(func.value, node) in importlib_util_names
        ):
            return True
        if (
            isinstance(func, ast.Attribute)
            and func.attr == "find_spec"
            and _reference_dotted(func.value, node) in importlib_util_names
        ):
            return True
        if (
            isinstance(func, ast.Attribute)
            and func.attr in machinery_loader_names
            and _reference_dotted(func.value, node) in importlib_machinery_names
        ):
            return True
        if isinstance(func, ast.Attribute) and func.attr == "find_spec":
            dotted = _reference_dotted(func.value, node)
            if isinstance(func.value, ast.Name) and _finder_instance_active(func.value.id, node):
                return True
            if isinstance(func.value, ast.Name) and _alias_active(func.value.id, source_finder_names, node):
                return True
            if isinstance(func.value, ast.Call) and _is_machinery_finder_constructor(func.value):
                return True
            dynamic_finder = _getattr_reference(func.value, node)
            if dynamic_finder is not None:
                parent, finder = dynamic_finder
                if parent in importlib_machinery_names and finder in machinery_finder_names:
                    return True
            if dotted:
                parent, _, finder = dotted.rpartition(".")
                if parent in importlib_machinery_names and finder in machinery_finder_names:
                    return True
        if (
            isinstance(func, ast.Attribute)
            and func.attr == "run_module"
            and _reference_dotted(func.value, node) in runpy_names
        ):
            return True
        if (
            isinstance(func, ast.Attribute)
            and func.attr == "__import__"
            and _reference_dotted(func.value, node) in builtins_names
        ):
            return True
        if isinstance(func, ast.Name) and any(
            _alias_active(func.id, names, node)
            for names in (
                import_module_names,
                spec_finder_names,
                spec_loader_names,
                module_from_spec_names,
                source_loader_names,
                run_module_names,
                builtin_import_names,
            )
        ):
            return True
    return False


def test_sqlite_schema_reuse_keeps_memory_databases_private_and_reopens_files(tmp_path):
    from contextlib import contextmanager

    import sqlalchemy as sa

    from tests._sqlite_compat import make_sqlite_engine

    @contextmanager
    def database(path=None):
        engine = make_sqlite_engine(path)
        try:
            with engine.begin() as conn:
                yield conn
        finally:
            engine.dispose()

    with database() as first, database() as second:
        first.exec_driver_sql("CREATE TABLE isolated_marker(value INTEGER)")
        assert not sa.inspect(second).has_table("isolated_marker")
        first.exec_driver_sql("INSERT INTO project(id, repository) VALUES ('p', 'repo')")
        assert second.exec_driver_sql("SELECT COUNT(*) FROM project").scalar_one() == 0
    with database() as third:
        assert not sa.inspect(third).has_table("isolated_marker")
        assert third.exec_driver_sql("SELECT COUNT(*) FROM project").scalar_one() == 0
        assert third.exec_driver_sql("PRAGMA foreign_keys").scalar_one() == 1

    path = tmp_path / "existing.db"
    with database(path) as conn:
        conn.exec_driver_sql("CREATE TABLE persisted_marker(value INTEGER)")
        conn.exec_driver_sql("INSERT INTO persisted_marker VALUES(42)")
    with database(path) as conn:
        assert conn.exec_driver_sql("SELECT value FROM persisted_marker").scalar_one() == 42


def test_sqlite_compat_uses_one_canonical_package_import():
    """禁止顶层别名导入，避免 GenericFunction 被重复注册。"""
    tests_dir = Path(__file__).parent
    offenders = []
    for path in tests_dir.glob("test_*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        if _uses_noncanonical_sqlite_compat_import(tree):
            offenders.append(path.name)
    assert offenders == []


def test_sqlite_compat_scanner_covers_static_and_dynamic_alias_forms():
    forbidden_sources = (
        "import _sqlite_compat",
        "from _sqlite_compat import make_sqlite_engine",
        "import importlib\nimportlib.import_module('_sqlite_compat')",
        "import importlib as il\nil.import_module('_sqlite_compat')",
        "from importlib import import_module\nimport_module('_sqlite_compat')",
        "from importlib import import_module as load\nload('_sqlite_compat')",
        "__import__('_sqlite_compat')",
        "from builtins import __import__ as load\nload('_sqlite_compat')",
        "import importlib.util\nimportlib.util.spec_from_file_location('_sqlite_compat', 'x.py')",
        "import importlib.util as iu\niu.spec_from_file_location('_sqlite_compat', 'x.py')",
        "from importlib.util import spec_from_file_location as load\nload('_sqlite_compat', 'x.py')",
        "import importlib as il\nil.util.spec_from_file_location('_sqlite_compat', 'x.py')",
        "from importlib import util\nutil.spec_from_file_location('_sqlite_compat', 'x.py')",
        "import importlib.machinery\nimportlib.machinery.SourceFileLoader('_sqlite_compat', 'x.py')",
        "import importlib.machinery as machinery\nmachinery.SourceFileLoader('_sqlite_compat', 'x.py')",
        "from importlib import machinery\nmachinery.SourceFileLoader('_sqlite_compat', 'x.py')",
        "from importlib.machinery import SourceFileLoader\nSourceFileLoader('_sqlite_compat', 'x.py')",
        "import importlib.util\nimportlib.util.find_spec('_sqlite_compat')",
        "import importlib.util\nimportlib.util.find_spec(name='_sqlite_compat')",
        "import importlib.util\nkwargs = {'name': '_sqlite_compat'}\nimportlib.util.find_spec(**kwargs)",
        "import importlib.util\nimportlib.util.find_spec(**{'name': '_sqlite_compat'})",
        "from importlib.util import find_spec as lookup\nlookup('_sqlite_compat')",
        "import importlib.util\nspec = importlib.util.find_spec('_sqlite_compat')\nimportlib.util.module_from_spec(spec)",
        "import importlib.util\nspec = importlib.util.find_spec('_sqlite_compat')\nimportlib.util.module_from_spec(spec=spec)",
        "from importlib.util import spec_from_file_location, module_from_spec\nspec = spec_from_file_location('_sqlite_compat', 'x.py')\nmodule_from_spec(spec)",
        "import importlib.util\nimportlib.util.spec_from_file_location(name='_sqlite_compat', location='x.py')",
        "from importlib.util import spec_from_loader, module_from_spec\nspec = spec_from_loader('_sqlite_compat', object())\nmodule_from_spec(spec)",
        "import importlib.util\nimportlib.util.spec_from_loader(name='_sqlite_compat', loader=object())",
        "import importlib.util\nkwargs = {'name': '_sqlite_compat', 'loader': object()}\nimportlib.util.spec_from_loader(**kwargs)",
        "import importlib.util\nkwargs = {'name': '_sqlite_compat'}\nspec = importlib.util.find_spec(**kwargs)\nimportlib.util.module_from_spec(**{'spec': spec})",
        "import importlib.util\nimportlib.util.module_from_spec(importlib.util.find_spec('_sqlite_compat'))",
        "from importlib.util import find_spec as lookup, module_from_spec as load\nload(lookup('_sqlite_compat'))",
        "from importlib.machinery import SourcelessFileLoader as load\nload('_sqlite_compat', 'x.py')",
        "from importlib.machinery import ExtensionFileLoader as load\nload('_sqlite_compat', 'x.py')",
        "from importlib.machinery import FileLoader as load\nload('_sqlite_compat', 'x.py')",
        "from importlib.machinery import NamespaceLoader as load\nload('_sqlite_compat', 'x.py')",
        "import importlib.machinery\nimportlib.machinery.SourceFileLoader(fullname='_sqlite_compat', path='x.py')",
        "import importlib.machinery\nloader = getattr(importlib.machinery, 'SourceFileLoader')\nloader(fullname='_sqlite_compat', path='x.py')",
        "import importlib.machinery\ngetattr(importlib.machinery, 'SourceFileLoader')('_sqlite_compat', 'x.py')",
        "import importlib.machinery\nimportlib.machinery.BuiltinImporter.find_spec('_sqlite_compat')",
        "import importlib.machinery\nimportlib.machinery.FrozenImporter.find_spec('_sqlite_compat')",
        "import importlib.machinery\nimportlib.machinery.PathFinder.find_spec('_sqlite_compat')",
        "import importlib.machinery\nimportlib.machinery.PathFinder.find_spec(fullname='_sqlite_compat')",
        "import importlib.machinery\ngetattr(importlib.machinery, 'PathFinder').find_spec(fullname='_sqlite_compat')",
        "import importlib.machinery\ngetattr(importlib.machinery, 'FileFinder')('.').find_spec('_sqlite_compat')",
        "import importlib.machinery\nimportlib.machinery.WindowsRegistryFinder.find_spec('_sqlite_compat')",
        "import importlib.machinery\nfinder = importlib.machinery.FileFinder('.')\nfinder.find_spec('_sqlite_compat')",
        "import importlib.machinery\nimportlib.machinery.FileFinder('.').find_spec('_sqlite_compat')",
        "import importlib.machinery\nfinder, other = importlib.machinery.FileFinder('.'), object()\nfinder.find_spec('_sqlite_compat')",
        "import importlib.machinery\nfinder, (other,) = (importlib.machinery.FileFinder('.'), object())\nfinder.find_spec('_sqlite_compat')",
        "from importlib.machinery import PathFinder as finder\nfinder.find_spec('_sqlite_compat')",
        "import importlib.machinery\nloader = importlib.machinery.SourceFileLoader\nloader('_sqlite_compat', 'x.py')",
        "import importlib.util\nfind = importlib.util.find_spec\nfind('_sqlite_compat')",
        "import importlib.machinery\nfinder = importlib.machinery.FileFinder\nfinder('.').find_spec('_sqlite_compat')",
        "from importlib.util import find_spec\nfrom importlib.machinery import SourceFileLoader\nfind_alias, loader_alias = find_spec, SourceFileLoader\nfind_alias('_sqlite_compat')\nloader_alias('_sqlite_compat', 'x.py')",
        "import importlib.util\nfind_alias, module_alias = importlib.util.find_spec, importlib.util.module_from_spec\nspec = find_alias('_sqlite_compat')\nmodule_alias(spec=spec)",
        "import importlib.util\nkwargs = {}\nkwargs.update({'name': '_sqlite_compat'})\nimportlib.util.find_spec(**kwargs)",
        "import importlib.util\nkwargs = {}\nkwargs.update(name='_sqlite_compat')\nimportlib.util.find_spec(**kwargs)",
        "import importlib.util\nkwargs = {}\nkwargs.update({'name': '_sqlite_compat'})\nspec = importlib.util.find_spec(**kwargs)\nimportlib.util.module_from_spec(**{'spec': spec})",
        "import importlib.util\nkwargs = {}\nkwargs |= {'name': '_sqlite_compat'}\nimportlib.util.find_spec(**kwargs)",
        "import importlib.util\nkwargs = {'other': 'value'} | {'name': '_sqlite_compat'}\nimportlib.util.find_spec(**kwargs)",
        "import importlib.util\nkwargs = {}\nkwargs.setdefault('name', '_sqlite_compat')\nimportlib.util.find_spec(**kwargs)",
        "import importlib.util\nkwargs = dict([('name', '_sqlite_compat')])\nimportlib.util.find_spec(**kwargs)",
        "import importlib.util\nname = '_sqlite_' + 'compat'\nkwargs = {'name': name}\nimportlib.util.find_spec(**kwargs)",
        "import importlib.util\nkwargs = {'name': '_' + 'sqlite_compat'}\nimportlib.util.find_spec(**kwargs)",
        "import importlib.util\nname = '_sqlite_compat'\nimportlib.util.find_spec(name=name)\nname = 'other_module'",
        "import importlib.util\nname = '_sqlite_compat'\nkwargs = {'name': name}\nname = 'other_module'\nimportlib.util.find_spec(**kwargs)",
        "import importlib.util\na = {'name': 'other_module'}\nb = a\nb.update(name='_sqlite_compat')\nimportlib.util.find_spec(**a)",
        "import importlib.util\na = b = {'name': 'other_module'}\na.update(name='_sqlite_compat')\nimportlib.util.find_spec(**b)",
        "import importlib.util\nkwargs = {}\nkwargs['name'] = '_sqlite_compat'\nimportlib.util.find_spec(**kwargs)",
        "import importlib.util\nkwargs = {'name': '_sqlite_compat'}\nkwargs.setdefault('name', 'other_module')\nimportlib.util.find_spec(**kwargs)",
        "import importlib.util\nga = getattr\nga(importlib.machinery, 'PathFinder').find_spec('_sqlite_compat')",
        "import importlib.util\nname = 'Path' + 'Finder'\ngetattr(importlib.machinery, name).find_spec('_sqlite_compat')",
        "import importlib.util\ngetattr(getattr(importlib, 'machinery'), 'PathFinder').find_spec('_sqlite_compat')",
        "from builtins import getattr as ga\nga(importlib.util, 'find_spec')('_sqlite_compat')",
        "import importlib\ngetattr(importlib, 'util').find_spec('_sqlite_compat')",
        "import importlib.machinery\nf = importlib.machinery.PathFinder.find_spec\nf('_sqlite_compat')",
        "import builtins\nga = builtins.getattr\nga(importlib.util, 'find_spec')('_sqlite_compat')",
        "import builtins\nbuiltins.getattr(importlib.util, 'find_spec')('_sqlite_compat')",
        "import importlib.machinery\npf = importlib.machinery.PathFinder\nf = pf.find_spec\nf('_sqlite_compat')",
        "import runpy\nrunpy.run_module('_sqlite_compat')",
        "import runpy\nrunpy.run_module(mod_name='_sqlite_compat')",
        "from runpy import run_module as load\nload('_sqlite_compat')",
        "import builtins as b\nb.__import__('_sqlite_compat')",
        "import builtins as b\nb.__import__(name='_sqlite_compat')",
    )
    for source in forbidden_sources:
        assert _uses_noncanonical_sqlite_compat_import(ast.parse(source))

    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse("from tests._sqlite_compat import make_sqlite_engine")
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "from importlib.util import spec_from_file_location, module_from_spec\n"
            "spec = spec_from_file_location('other_module', 'x.py')\n"
            "module_from_spec(spec)"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "from importlib.util import spec_from_loader, module_from_spec\n"
            "spec = spec_from_loader(name='other_module', loader=object())\n"
            "module_from_spec(spec=spec)"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "import importlib.util\n"
            "kwargs = {'name': 'other_module'}\n"
            "importlib.util.find_spec(**kwargs)"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "import importlib.util\n"
            "kwargs = {}\n"
            "kwargs.update({'name': 'other_module'})\n"
            "importlib.util.find_spec(**kwargs)"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "import importlib.util\n"
            "kwargs = {'name': '_sqlite_compat'}\n"
            "kwargs = object()\n"
            "importlib.util.find_spec(**kwargs)"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "import importlib.util\n"
            "kwargs = {'name': 'other_module'}\n"
            "importlib.util.find_spec(**kwargs)\n"
            "kwargs.update(name='_sqlite_compat')"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "import importlib.util\n"
            "kwargs = {}\n"
            "kwargs |= {'name': 'other_module'}\n"
            "importlib.util.find_spec(**kwargs)"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "import importlib.util\n"
            "kwargs = {'name': 'other_module'}\n"
            "kwargs.setdefault('name', '_sqlite_compat')\n"
            "importlib.util.find_spec(**kwargs)"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "import importlib.util\n"
            "kwargs = {'name': '_sqlite_compat'}\n"
            "kwargs.clear()\n"
            "importlib.util.find_spec(**kwargs)"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "import importlib.util\n"
            "kwargs = {'name': '_sqlite_compat'}\n"
            "del kwargs['name']\n"
            "importlib.util.find_spec(**kwargs)"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "import importlib.util\n"
            "a = {'name': '_sqlite_compat'}\n"
            "b = a\n"
            "b.update(name='other_module')\n"
            "importlib.util.find_spec(**a)"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "from importlib.util import module_from_spec\n"
            "spec = object()\n"
            "module_from_spec(spec)"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "from importlib.util import find_spec\n"
            "load = find_spec\n"
            "load = print\n"
            "load('_sqlite_compat')"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "from importlib.util import find_spec\n"
            "load = find_spec\n"
            "load = print\n"
            "load('_sqlite_compat')\n"
            "load = find_spec"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "from builtins import getattr as ga\n"
            "ga = print\n"
            "ga(importlib.util, 'find_spec')('_sqlite_compat')\n"
            "ga = getattr"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "import importlib.machinery\n"
            "finder = importlib.machinery.FileFinder('.')\n"
            "finder = object()\n"
            "finder.find_spec('_sqlite_compat')"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "import importlib.machinery\n"
            "pf = importlib.machinery.PathFinder\n"
            "find = pf.find_spec\n"
            "find = print\n"
            "find('_sqlite_compat')\n"
            "find = pf.find_spec"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "import importlib.machinery\n"
            "finder = importlib.machinery.FileFinder('.')\n"
            "finder = object()\n"
            "finder.find_spec('_sqlite_compat')\n"
            "finder = importlib.machinery.FileFinder('.')"
        )
    )
    assert not _uses_noncanonical_sqlite_compat_import(
        ast.parse(
            "import importlib.util\n"
            "a = b = {'name': '_sqlite_compat'}\n"
            "a.clear()\n"
            "importlib.util.find_spec(**b)"
        )
    )
