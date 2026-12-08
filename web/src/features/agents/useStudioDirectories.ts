import { listAgentModels, listSkills, listToolCatalog } from "@/lib/api";
import { useResourceQuery } from "@/hooks/useResourceQuery";

export function useStudioDirectories() {
  const models = useResourceQuery(listAgentModels, []);
  const toolDirectory = useResourceQuery(listToolCatalog, { builtin: [], user_tools: [] });
  const skills = useResourceQuery(listSkills, []);
  return { models, toolDirectory, skills };
}
