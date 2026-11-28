package com.arsenal.agentic.mcp;

import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import com.arsenal.agentic.mcp.McpFunctionCallbacks.ToolGroup;

import org.springframework.ai.tool.ToolCallback;

/**
 * Partitions tool callbacks into {@link ToolGroup}s and hands out scoped subsets per route.
 *
 * <p>Why scope at all, when the model could just see every tool? Fewer tools means fewer
 * schema tokens per request, fewer wrong-tool calls, and a smaller blast radius when a
 * prompt injection succeeds: a document-reading route simply has no customer-data tool to
 * misuse.
 *
 * <p>The constructor fails application startup if any {@code @Tool} is not assigned to a
 * group, or a group names a tool that does not exist. Adding an unscoped tool is a build
 * break, not a silent privilege escalation. Immutable after construction, so thread-safe.
 */
public final class ToolRegistry {

    private final Map<String, ToolCallback> byName;

    public ToolRegistry(ToolCallback[] callbacks) {
        Map<String, ToolCallback> map = new TreeMap<>();
        for (ToolCallback callback : callbacks) {
            String name = callback.getToolDefinition().name();
            if (map.put(name, callback) != null) {
                throw new IllegalStateException("Duplicate tool name: " + name);
            }
        }
        Set<String> grouped = new HashSet<>();
        for (ToolGroup group : ToolGroup.values()) {
            grouped.addAll(group.toolNames());
        }
        Set<String> ungrouped = new HashSet<>(map.keySet());
        ungrouped.removeAll(grouped);
        if (!ungrouped.isEmpty()) {
            throw new IllegalStateException("Every @Tool must belong to a ToolGroup (least privilege). Unassigned: "
                    + ungrouped);
        }
        Set<String> missing = new HashSet<>(grouped);
        missing.removeAll(map.keySet());
        if (!missing.isEmpty()) {
            throw new IllegalStateException("ToolGroup references tools that do not exist: " + missing);
        }
        this.byName = Map.copyOf(map);
    }

    /** Callbacks for the given groups, sorted by name (stable order keeps prompt caching effective). */
    public List<ToolCallback> forGroups(ToolGroup... groups) {
        Set<ToolGroup> selected = groups.length == 0 ? EnumSet.noneOf(ToolGroup.class) : EnumSet.of(groups[0], groups);
        Set<String> names = new TreeSet<>();
        selected.forEach(g -> names.addAll(g.toolNames()));
        return names.stream().map(byName::get).toList();
    }

    public List<ToolCallback> all() {
        return forGroups(ToolGroup.values());
    }

    public Set<String> toolNames() {
        return new TreeSet<>(byName.keySet());
    }
}
