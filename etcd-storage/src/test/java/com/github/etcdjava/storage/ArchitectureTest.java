package com.github.etcdjava.storage;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import org.junit.BeforeClass;
import org.junit.Test;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.*;

/**
 * 架构合规性测试：使用 ArchUnit 验证模块间的依赖方向符合设计意图。
 *
 * <p>设计约束（单向依赖，禁止反向）：
 * <pre>
 *   etcd-server → etcd-kvstore → etcd-raft → etcd-storage
 * </pre>
 *
 * <p>每层只能依赖其下层，不允许跨层或反向依赖。
 */
public class ArchitectureTest {

    private static JavaClasses allClasses;

    @BeforeClass
    public static void loadClasses() {
        // 加载 etcd-storage 包（当前可见的类）
        // 注意：完整的跨模块验证需要在聚合模块中运行，此处验证 storage 包内部规则
        allClasses = new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .importPackages("com.github.etcdjava.storage");
    }

    /**
     * storage 包不应依赖上层模块（raft、kvstore、server）。
     * etcd-storage 是最底层，不应向上依赖。
     */
    @Test
    public void storagePackageShouldNotDependOnUpperLayers() {
        ArchRule rule = noClasses()
            .that().resideInAPackage("com.github.etcdjava.storage..")
            .should().dependOnClassesThat()
            .resideInAnyPackage(
                "com.github.etcdjava.raft..",
                "com.github.etcdjava.kvstore..",
                "com.github.etcdjava.server.."
            );
        rule.check(allClasses);
    }

    /**
     * Storage 接口的实现类必须在同一包内。
     */
    @Test
    public void storageImplementationsShouldBeInStoragePackage() {
        ArchRule rule = classes()
            .that().implement(Storage.class)
            .should().resideInAPackage("com.github.etcdjava.storage..");
        rule.check(allClasses);
    }

    /**
     * FileStorage 必须实现 Storage 接口（不允许绕过接口直接使用实现类）。
     */
    @Test
    public void fileStorageShouldImplementStorageInterface() {
        ArchRule rule = classes()
            .that().areAssignableTo(FileStorage.class)
            .should().implement(Storage.class);
        rule.check(allClasses);
    }

    /**
     * StorageException 必须继承 RuntimeException（不使用 checked exception）。
     */
    @Test
    public void storageExceptionShouldExtendRuntimeException() {
        ArchRule rule = classes()
            .that().haveSimpleName("StorageException")
            .should().beAssignableTo(RuntimeException.class);
        rule.check(allClasses);
    }

    /**
     * 数据模型类（LogEntry、HardState 等）不应依赖 FileStorage 实现。
     * 保持数据模型的纯粹性，避免模型类与 IO 实现耦合。
     */
    @Test
    public void dataModelsShouldNotDependOnFileStorage() {
        ArchRule rule = noClasses()
            .that().haveSimpleNameNotContaining("Storage")
            .and().haveSimpleNameNotContaining("Wal")
            .should().dependOnClassesThat()
            .haveSimpleName("FileStorage");
        rule.check(allClasses);
    }
}
